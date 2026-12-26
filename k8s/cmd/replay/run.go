package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/k8s/plugin"
)

const (
	labelReplay  = "gpusched/replay"
	labelIndex   = "gpusched/index"
	labelAttempt = "gpusched/attempt"
)

// Modes are the schedulers compared.
//
//	default  the scheduler of the cluster, with a ResourceQuota per namespace
//	kueue    Kueue with fair sharing, borrowing, reclaim and topology
//	plugin   the FairShare plugin
var modes = map[string]string{"default": "default-scheduler", "kueue": "default-scheduler", "plugin": "gpusched"}

// result is what one replay measured. Times are trace hours.
type result struct {
	Mode        string  `json:"mode"`
	Policy      string  `json:"policy,omitempty"`
	Kubernetes  string  `json:"kubernetes"`
	Jobs        int     `json:"jobs"`
	Nodes       int     `json:"nodes"`
	GPUs        int     `json:"gpus"`
	TimeScale   float64 `json:"time_scale"`
	WallMinutes float64 `json:"wall_minutes"`
	Measured    stats   `json:"measured"`
	// Simulated is the same jobs on the same nodes in the simulator.
	Simulated *stats    `json:"simulated,omitempty"`
	WaitHours []float64 `json:"wait_h"`
}

type stats struct {
	WaitP50H       float64 `json:"wait_p50_h"`
	WaitP95H       float64 `json:"wait_p95_h"`
	WaitMeanH      float64 `json:"wait_mean_h"`
	LargeWaitMaxH  float64 `json:"large_wait_max_h"`
	GPUsHeld       float64 `json:"gpus_held"` // share of capacity while jobs arrive
	Preemptions    int     `json:"preemptions"`
	LostGPUHours   float64 `json:"lost_gpu_hours"`
	NotStarted     int     `json:"not_started"`
	FailedAttempts int     `json:"failed_attempts,omitempty"`
}

type job struct {
	*model.Job
	idx, n    int
	name      string
	attempt   int
	created   int             // pods of this attempt that exist or existed
	up        map[string]bool // running pods of this attempt
	submitted bool
	running   bool
	done      bool
	runStart  time.Time
	left      float64 // trace seconds of work left
	wait      float64 // trace seconds from submit to first start, or -1
	stops     int
}

type driver struct {
	ctx    context.Context
	client kubernetes.Interface
	mode   string
	scale  float64
	ckpt   float64
	start  time.Time
	jobs   []*job
	quota  map[string]int
	used   map[string]int
	// blocked are jobs whose namespace has no quota left, in submit order.
	blocked []*job
	heldInt float64
	held    int
	heldAt  time.Time
	res     stats
	calls   sync.WaitGroup
	slots   chan struct{}
}

func connect() (kubernetes.Interface, error) {
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
	if err != nil {
		return nil, err
	}
	cfg.QPS, cfg.Burst = 500, 1000
	return kubernetes.NewForConfig(cfg)
}

// watch sends every change of a replayed pod to the channel.
func watch(ctx context.Context, client kubernetes.Interface) (<-chan *v1.Pod, <-chan *v1.Pod, error) {
	f := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = labelReplay }))
	changed, gone := make(chan *v1.Pod, 100_000), make(chan *v1.Pod, 100_000)
	inf := f.Core().V1().Pods().Informer()
	if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(o any) { changed <- o.(*v1.Pod) },
		UpdateFunc: func(_, o any) { changed <- o.(*v1.Pod) },
		DeleteFunc: func(o any) {
			if d, ok := o.(cache.DeletedFinalStateUnknown); ok {
				o = d.Obj
			}
			gone <- o.(*v1.Pod)
		},
	}); err != nil {
		return nil, nil, err
	}
	f.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), inf.HasSynced) {
		return nil, nil, fmt.Errorf("the pod watch did not start")
	}
	return changed, gone, nil
}

func run(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	sf := addSliceFlags(fs)
	mode := fs.String("mode", "plugin", "scheduler to use: default, kueue, plugin")
	policy := fs.String("policy", "fair", "policy the plugin runs, for the comparison with the simulator")
	scale := fs.Float64("time-scale", 120, "trace seconds per second")
	limit := fs.Duration("limit", 90*time.Minute, "stop after this long even if some jobs have not started")
	ckpt := fs.Duration("checkpoint", 0, "stopped jobs resume from a checkpoint written after this much work (0 = they start again)")
	out := fs.String("out", "", "write the result here")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if modes[*mode] == "" {
		return fmt.Errorf("unknown mode %q", *mode)
	}
	s, err := sf.read()
	if err != nil {
		return err
	}
	client, err := connect()
	if err != nil {
		return err
	}
	version, err := client.Discovery().ServerVersion()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	changed, gone, err := watch(ctx, client)
	if err != nil {
		return err
	}
	d := &driver{ctx: ctx, client: client, mode: *mode, scale: *scale, ckpt: ckpt.Seconds(), quota: map[string]int{}, used: map[string]int{}, slots: make(chan struct{}, 32)}
	for _, t := range s.cluster.Teams {
		d.quota[t.Name] = t.Quota
	}
	largest := 0
	for _, n := range s.cluster.Nodes {
		largest = max(largest, n.GPUs)
	}
	for i, m := range s.jobs {
		d.jobs = append(d.jobs, &job{Job: m, idx: i, n: m.GPUs / m.PodGPUs, name: fmt.Sprintf("job-%05d", i), up: map[string]bool{}, left: m.Duration, wait: -1})
	}
	d.start = time.Now()
	d.heldAt = d.start
	if err := d.loop(changed, gone, *limit); err != nil {
		return err
	}
	d.calls.Wait()

	lastSubmit := s.jobs[len(s.jobs)-1].Submit
	r := result{Mode: *mode, Kubernetes: version.GitVersion, Jobs: len(d.jobs), Nodes: len(s.cluster.Nodes), GPUs: s.cluster.TotalGPUs(), TimeScale: *scale, WallMinutes: time.Since(d.start).Minutes(), Measured: d.res}
	r.Measured.GPUsHeld = d.heldInt * *scale / (lastSubmit * float64(r.GPUs))
	var waits []float64
	for _, j := range d.jobs {
		w := j.wait
		if w < 0 { // still waiting: count what it has waited so far
			w = max(0, time.Since(d.start).Seconds()**scale-j.Submit)
			r.Measured.NotStarted++
		}
		waits = append(waits, w/3600)
		if j.GPUs > largest {
			r.Measured.LargeWaitMaxH = max(r.Measured.LargeWaitMaxH, w/3600)
		}
	}
	r.WaitHours = waits
	r.Measured.WaitP50H, r.Measured.WaitP95H = sim.Percentile(waits, .5), sim.Percentile(waits, .95)
	for _, w := range waits {
		r.Measured.WaitMeanH += w / float64(len(waits))
	}
	if *mode != "kueue" {
		name := "fifo"
		if *mode == "plugin" {
			name = *policy
			r.Policy = *policy
		}
		if r.Simulated, err = simulate(s, name, ckpt.Seconds()); err != nil {
			return err
		}
	}
	r.print()
	if *out == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		return err
	}
	for i := range r.WaitHours {
		r.WaitHours[i] = math.Round(r.WaitHours[i]*1000) / 1000
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return os.WriteFile(*out, append(b, '\n'), 0o644)
}

// simulate runs the same jobs on the same cluster in the simulator.
func simulate(s *slice, policy string, ckpt float64) (*stats, error) {
	po, err := sched.Preset(policy)
	if err != nil {
		return nil, err
	}
	jobs := make([]*model.Job, len(s.jobs))
	for i, j := range s.jobs {
		c := *j
		jobs[i] = &c
	}
	o := sim.DefaultOptions()
	o.CheckpointEvery = ckpt
	m, err := sim.Run(s.cluster, &trace.Trace{Jobs: jobs}, sched.New(po), o)
	if err != nil {
		return nil, err
	}
	return &stats{WaitP50H: m.WaitP50Min / 60, WaitP95H: m.WaitP95Min / 60, WaitMeanH: m.WaitMeanMin / 60, LargeWaitMaxH: m.LargeWaitMaxMin / 60,
		GPUsHeld: m.UtilAllocated, Preemptions: m.Preemptions, LostGPUHours: m.LostGPUHours, NotStarted: m.NeverStarted}, nil
}

func (r *result) print() {
	fmt.Printf("%d jobs on %d GPUs (%d nodes), Kubernetes %s, %gx, %.1f minutes\n", r.Jobs, r.GPUs, r.Nodes, r.Kubernetes, r.TimeScale, r.WallMinutes)
	row := func(name string, s stats) {
		fmt.Printf("ROW | %s | %.2f h | %.2f h | %.2f h | %.1f h | %.1f%% | %d | %.0f | %d |\n", name, s.WaitP50H, s.WaitP95H, s.WaitMeanH, s.LargeWaitMaxH, s.GPUsHeld*100, s.Preemptions, s.LostGPUHours, s.NotStarted)
	}
	fmt.Println("ROW | | wait p50 | wait p95 | wait mean | longest large | held | preempted | GPU-hours lost | not started |")
	row(r.Mode, r.Measured)
	if r.Simulated != nil {
		row(r.Mode+" in the simulator", *r.Simulated)
	}
}

// loop drives the replay until every job has started or the limit is up.
func (d *driver) loop(changed, gone <-chan *v1.Pod, limit time.Duration) error {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	next, started, said := 0, 0, time.Now()
	for {
		select {
		case pod := <-changed:
			started += d.podChanged(pod, pod.DeletionTimestamp != nil || pod.Status.Phase == v1.PodFailed)
			continue
		case pod := <-gone:
			started += d.podChanged(pod, true)
			continue
		case <-tick.C:
		}
		now := time.Now()
		for next < len(d.jobs) && now.Sub(d.start).Seconds()*d.scale >= d.jobs[next].Submit {
			d.submit(d.jobs[next])
			next++
		}
		for _, j := range d.jobs[:next] {
			if j.running && now.Sub(j.runStart).Seconds()*d.scale >= j.left {
				d.finish(j)
			}
		}
		if now.Sub(said) > time.Minute {
			said = now
			fmt.Printf("%s: %d submitted, %d started, %d GPUs held, %d preemptions\n", now.Sub(d.start).Round(time.Second), next, started, d.held, d.res.Preemptions)
		}
		if started == len(d.jobs) || now.Sub(d.start) > limit {
			return nil
		}
	}
}

func (d *driver) hold(gpus int) {
	now := time.Now()
	last := d.start.Add(time.Duration(d.jobs[len(d.jobs)-1].Submit / d.scale * float64(time.Second)))
	if d.heldAt.Before(last) {
		until := now
		if until.After(last) {
			until = last
		}
		d.heldInt += float64(d.held) * until.Sub(d.heldAt).Seconds()
	}
	d.held += gpus
	d.heldAt = now
}

func (d *driver) submit(j *job) {
	if d.mode == "default" && d.used[j.Team]+j.GPUs > d.quota[j.Team] {
		// The API server would refuse the pods. Try again when one of the
		// namespace's jobs ends, as a Job controller would, but at once.
		d.blocked = append(d.blocked, j)
		return
	}
	d.used[j.Team] += j.GPUs
	d.create(j)
}

func (d *driver) freeQuota(j *job) {
	d.used[j.Team] -= j.GPUs
	left := d.blocked[:0]
	var now []*job
	for _, b := range d.blocked {
		if b.Team == j.Team && d.used[b.Team]+b.GPUs <= d.quota[b.Team] {
			d.used[b.Team] += b.GPUs
			now = append(now, b)
		} else {
			left = append(left, b)
		}
	}
	d.blocked = left
	for _, b := range now {
		d.create(b)
	}
}

func (d *driver) group(j *job) string { return fmt.Sprintf("%s-%d", j.name, j.attempt) }

func (d *driver) create(j *job) {
	j.submitted = true
	for i := range j.n {
		pod := d.pod(j, i)
		d.call(func() error {
			for try := 0; ; try++ {
				_, err := d.client.CoreV1().Pods(pod.Namespace).Create(d.ctx, pod, metav1.CreateOptions{})
				// The quota controller needs a moment to see that a pod ended.
				if err == nil || !apierrors.IsForbidden(err) || try == 100 {
					return err
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
	}
}

// call runs an API call in the background. A call that fails would make the
// measurement wrong, so it ends the program.
func (d *driver) call(f func() error) {
	d.calls.Add(1)
	go func() {
		defer d.calls.Done()
		d.slots <- struct{}{}
		defer func() { <-d.slots }()
		if err := f(); err != nil && !apierrors.IsNotFound(err) && d.ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "replay: API call failed:", err)
			os.Exit(1)
		}
	}()
}

func (d *driver) pod(j *job, i int) *v1.Pod {
	labels := map[string]string{labelReplay: "true", labelIndex: strconv.Itoa(j.idx), labelAttempt: strconv.Itoa(j.attempt)}
	notes := map[string]string{}
	if d.mode == "kueue" {
		labels["kueue.x-k8s.io/queue-name"] = "gpus"
		labels["kueue.x-k8s.io/pod-group-name"] = d.group(j)
		notes["kueue.x-k8s.io/pod-group-total-count"] = strconv.Itoa(j.n)
		if j.n > 1 {
			notes["kueue.x-k8s.io/podset-preferred-topology"] = "gpusched/rack"
		} else {
			notes["kueue.x-k8s.io/podset-unconstrained-topology"] = "true"
		}
	} else {
		labels[plugin.LabelJob] = d.group(j)
		notes[plugin.AnnPods] = strconv.Itoa(j.n)
		notes[plugin.AnnEstimate] = time.Duration(j.left * float64(time.Second)).String()
		notes[plugin.AnnQueuedSince] = d.start.Add(time.Duration(j.Submit / d.scale * float64(time.Second))).Format(time.RFC3339Nano)
		notes[plugin.AnnPreemptions] = strconv.Itoa(j.stops)
	}
	grace := int64(0)
	gpus := v1.ResourceList{plugin.ResourceGPU: *resource.NewQuantity(int64(j.PodGPUs), resource.DecimalSI)}
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: j.Team, Name: fmt.Sprintf("%s-%d", d.group(j), i), Labels: labels, Annotations: notes},
		Spec: v1.PodSpec{
			SchedulerName: modes[d.mode], RestartPolicy: v1.RestartPolicyNever, TerminationGracePeriodSeconds: &grace,
			Tolerations: []v1.Toleration{{Key: "kwok.x-k8s.io/node", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}},
			Containers:  []v1.Container{{Name: "main", Image: "job", Resources: v1.ResourceRequirements{Requests: gpus, Limits: gpus}}},
		},
	}
}

// podChanged follows one pod and returns 1 if its job started for the first
// time.
func (d *driver) podChanged(pod *v1.Pod, lost bool) int {
	idx, err := strconv.Atoi(pod.Labels[labelIndex])
	if err != nil || idx >= len(d.jobs) {
		return 0
	}
	j := d.jobs[idx]
	if j.done || !j.submitted || pod.Labels[labelAttempt] != strconv.Itoa(j.attempt) {
		return 0
	}
	if lost {
		d.stopped(j)
		return 0
	}
	if pod.Status.Phase != v1.PodRunning || j.up[pod.Name] {
		return 0
	}
	j.up[pod.Name] = true
	d.hold(j.PodGPUs)
	if len(j.up) < j.n {
		return 0
	}
	j.running, j.runStart = true, time.Now()
	if j.wait >= 0 {
		return 0
	}
	j.wait = max(0, time.Since(d.start).Seconds()*d.scale-j.Submit)
	return 1
}

// stopped handles a job that lost a pod: what is left of it goes, and it is
// submitted again with the work it had not saved.
func (d *driver) stopped(j *job) {
	if j.running {
		did := time.Since(j.runStart).Seconds() * d.scale
		saved := 0.0
		if d.ckpt > 0 {
			saved = math.Floor(did/d.ckpt) * d.ckpt
		}
		j.left -= saved
		d.res.LostGPUHours += (did - saved) * float64(j.GPUs) / 3600
	}
	d.hold(-len(j.up) * j.PodGPUs)
	d.res.Preemptions++
	for i := range j.n {
		name := fmt.Sprintf("%s-%d", d.group(j), i)
		d.call(func() error { return d.client.CoreV1().Pods(j.Team).Delete(d.ctx, name, metav1.DeleteOptions{}) })
	}
	j.stops++
	j.attempt++
	j.up, j.running = map[string]bool{}, false
	d.create(j)
}

// finish ends a job: its pods succeed, which frees their GPUs and quota.
func (d *driver) finish(j *job) {
	j.done, j.running = true, false
	d.hold(-len(j.up) * j.PodGPUs)
	patch := []byte(`{"status":{"phase":"Succeeded"}}`)
	for name := range j.up {
		d.call(func() error {
			_, err := d.client.CoreV1().Pods(j.Team).Patch(d.ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
			return err
		})
	}
	if d.mode == "default" {
		d.freeQuota(j)
	}
}

// burst submits many one-GPU pods at once and measures how fast they are bound.
func burst(args []string) error {
	fs := flag.NewFlagSet("burst", flag.ContinueOnError)
	mode := fs.String("mode", "plugin", "name for the record: plugin, or upstream for the same scheduler without it")
	pods := fs.Int("pods", 5000, "pods to submit")
	teams := fs.Int("teams", 4, "namespaces team-0, team-1, ... to spread them over")
	gang := fs.Int("gang", 1, "pods per job")
	gpus := fs.Int("gpus", 1, "GPUs per pod")
	nodes := fs.Int("nodes", 0, "number of nodes, for the record")
	limit := fs.Duration("limit", 15*time.Minute, "stop after this long")
	out := fs.String("out", "", "write the result here")
	if err := fs.Parse(args); err != nil {
		return err
	}
	client, err := connect()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	changed, _, err := watch(ctx, client)
	if err != nil {
		return err
	}
	d := &driver{ctx: ctx, client: client, mode: "plugin", scale: 1, slots: make(chan struct{}, 64), start: time.Now()}
	for i := range *pods / *gang {
		m := &model.Job{Team: fmt.Sprintf("team-%d", i%*teams), GPUs: *gpus * *gang, PodGPUs: *gpus, Duration: 3600}
		j := &job{Job: m, idx: i, n: *gang, name: fmt.Sprintf("job-%05d", i), left: 3600}
		d.jobs = append(d.jobs, j)
		d.create(j)
	}
	d.calls.Wait()
	submitted := time.Since(d.start)
	fmt.Printf("%d pods submitted in %s\n", *pods, submitted.Round(time.Millisecond))
	bound := map[string]bool{}
	var latencies []float64
	var last time.Time
	deadline := time.After(*limit)
	want := *pods / *gang * *gang
	for len(bound) < want {
		select {
		case pod := <-changed:
			if pod.Spec.NodeName != "" && !bound[pod.Name] {
				bound[pod.Name] = true
				last = time.Now()
				latencies = append(latencies, last.Sub(d.start).Seconds())
			}
			continue
		case <-deadline:
		}
		break
	}
	r := map[string]any{"mode": *mode, "nodes": *nodes, "pods": want, "gang": *gang, "gpus_per_pod": *gpus, "submit_s": submitted.Seconds(),
		"bound": len(bound), "all_bound_s": last.Sub(d.start).Seconds(), "bound_p50_s": sim.Percentile(latencies, .5), "pods_per_s": float64(len(bound)) / last.Sub(d.start).Seconds()}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	fmt.Println("ROW", strings.TrimSpace(string(b)))
	if len(bound) < want {
		return fmt.Errorf("only %d of %d pods were bound in %s", len(bound), want, *limit)
	}
	if *out == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		return err
	}
	return os.WriteFile(*out, append(b, '\n'), 0o644)
}
