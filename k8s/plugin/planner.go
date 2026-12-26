package plugin

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
)

// planner turns the pods and nodes of a cluster into the state a policy works
// on, and the policy's decisions back into pods to bind and pods to delete. It
// builds that state again for every round, so nothing is lost when the
// scheduler restarts. It is not safe for concurrent use.
type planner struct {
	args      Args
	scheduler string // pods of other schedulers only take up room
	policy    *sched.Policy
	// placed are the jobs the policy has started whose pods are not all bound
	// yet, by job key.
	placed map[string]*placement
}

// placement is where the pods of a started job go.
type placement struct {
	nodes map[types.UID]string
	gpus  int // per pod
	at    time.Time
	// ready means the GPUs are free. Until then the pods wait for the jobs
	// that were stopped for them to leave.
	ready   bool
	readyAt time.Time
	// reserved are the pods that passed every other check and wait for the
	// rest of the job.
	reserved map[types.UID]bool
}

// decision is what one round wants done.
type decision struct {
	activate []*v1.Pod // pods that may be bound now
	stop     []*v1.Pod // pods to delete
	problems map[*v1.Pod]string
}

func newPlanner(args Args, scheduler string) (*planner, error) {
	po, err := sched.Preset(args.Policy)
	if err != nil {
		return nil, err
	}
	return &planner{args: args, scheduler: scheduler, policy: sched.New(po), placed: map[string]*placement{}}, nil
}

// clock converts a time to the seconds the policy counts in.
func (p *planner) clock(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 * p.args.TimeScale }

// podGroup is the pods of one job.
type podGroup struct {
	key     string
	pods    []*v1.Pod // not shutting down, by name
	leaving []*v1.Pod // shutting down
	bound   int
}

func (g *podGroup) waiting() []*v1.Pod {
	var out []*v1.Pod
	for _, pod := range g.pods {
		if pod.Spec.NodeName == "" {
			out = append(out, pod)
		}
	}
	return out
}

// round runs the policy once over the cluster as it is.
func (p *planner) round(nodes []*v1.Node, pods []*v1.Pod, now time.Time) decision {
	d := decision{problems: map[*v1.Pod]string{}}
	c := &model.Cluster{Name: "live", Teams: append([]model.Team(nil), p.args.Teams...)}
	index := map[string]int{}
	sorted := append([]*v1.Node(nil), nodes...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a].Name < sorted[b].Name })
	for _, n := range sorted {
		gpus := quantity(n.Status.Allocatable, ResourceGPU)
		if gpus <= 0 || !usable(n) {
			continue
		}
		index[n.Name] = len(c.Nodes)
		c.Nodes = append(c.Nodes, model.Node{
			ID: n.Name, GPUs: gpus, GPUType: n.Labels[LabelGPUType], Rack: n.Labels[p.args.RackLabel],
			CPUs: n.Status.Allocatable.Cpu().AsApproximateFloat64(), MemGB: n.Status.Allocatable.Memory().AsApproximateFloat64() / 1e9,
		})
	}

	groups := map[string]*podGroup{}
	held := map[string]int{} // GPUs bound per node, by any pod that is still there
	type taken struct {
		node string
		gpus int
	}
	var others []taken
	for _, pod := range pods {
		gpus := PodGPUs(pod)
		if gpus == 0 || pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
			continue
		}
		if pod.Spec.NodeName != "" {
			held[pod.Spec.NodeName] += gpus
		}
		if pod.Spec.SchedulerName != p.scheduler {
			if pod.Spec.NodeName != "" {
				others = append(others, taken{pod.Spec.NodeName, gpus})
			}
			continue
		}
		key := JobKey(pod)
		g := groups[key]
		if g == nil {
			g = &podGroup{key: key}
			groups[key] = g
		}
		if pod.DeletionTimestamp != nil {
			g.leaving = append(g.leaving, pod)
			if pod.Spec.NodeName != "" {
				others = append(others, taken{pod.Spec.NodeName, gpus})
			}
			continue
		}
		g.pods = append(g.pods, pod)
		if pod.Spec.NodeName != "" {
			g.bound++
		}
	}
	keys := make([]string, 0, len(groups))
	for key, g := range groups {
		sort.Slice(g.pods, func(a, b int) bool { return g.pods[a].Name < g.pods[b].Name })
		keys = append(keys, key)
	}
	sort.Strings(keys)
	p.forget(groups, now)

	// waits maps what the policy sees back to the pods that wait.
	waits := map[string][]*v1.Pod{}
	opts := sim.DefaultOptions()
	opts.RestartCost = p.args.RestartCostSeconds
	st := sim.NewLive(c, opts, p.clock(now),
		func(r *sim.Running) { p.place(c, r, waits[r.Job.ID], now) },
		func(r *sim.Running) {
			key := strings.TrimSuffix(r.Job.ID, restSuffix)
			delete(p.placed, key)
			d.stop = append(d.stop, groups[key].pods...)
		})
	var queue []*model.Job
	for _, key := range keys {
		g := groups[key]
		if len(g.pods) == 0 {
			continue
		}
		if why := g.check(); why != "" {
			d.problems[g.pods[0]] = why
			continue
		}
		waiting := g.waiting()
		if pl := p.placed[key]; pl != nil {
			// Started: count all of it where it is or will be.
			st.Hold(p.job(g, g.pods, key), g.gpusByNode(index, pl), p.clock(pl.at), p.savedAt(g))
			continue
		}
		if g.bound > 0 {
			st.Hold(p.job(g, g.pods[:g.bound:g.bound], key), g.gpusByNode(index, nil), p.clock(g.started(now)), p.savedAt(g))
		}
		// The rest of a job can start once all its pods exist. Normally that
		// is the whole job; after a restart, or when one pod was replaced, it
		// is the part that is not running.
		if len(waiting) > 0 && len(g.pods) >= g.size() {
			id := key
			if g.bound > 0 {
				id += restSuffix
			}
			j := p.job(g, waiting, id)
			waits[id] = waiting
			queue = append(queue, j)
		}
	}
	for _, t := range others {
		if i, ok := index[t.node]; ok {
			st.Block(i, t.gpus)
		}
	}
	for _, j := range queue {
		if st.Fits(j) {
			st.Enqueue(j)
		}
	}
	if len(c.Nodes) > 0 {
		p.policy.Round(st)
	}
	d.activate = p.release(groups, sorted, held, now)
	return d
}

const restSuffix = "#rest"

// place records where the policy put a job: its waiting pods in name order
// on its nodes in name order.
func (p *planner) place(c *model.Cluster, r *sim.Running, waiting []*v1.Pod, now time.Time) {
	perNode := map[int]int{}
	for _, s := range r.Slots {
		perNode[s.Node]++
	}
	nodes := make([]int, 0, len(perNode))
	for i := range perNode {
		nodes = append(nodes, i)
	}
	sort.Ints(nodes)
	pl := &placement{nodes: map[types.UID]string{}, gpus: r.Job.PodGPUs, at: now, reserved: map[types.UID]bool{}}
	k := 0
	for _, i := range nodes {
		for n := perNode[i] / r.Job.PodGPUs; n > 0; n-- {
			pl.nodes[waiting[k].UID] = c.Nodes[i].ID
			k++
		}
	}
	p.placed[strings.TrimSuffix(r.Job.ID, restSuffix)] = pl
}

// release returns the pods of started jobs that still have to be bound and
// whose GPUs are free by now.
func (p *planner) release(groups map[string]*podGroup, nodes []*v1.Node, held map[string]int, now time.Time) []*v1.Pod {
	room := map[string]int{}
	for _, n := range nodes {
		room[n.Name] = quantity(n.Status.Allocatable, ResourceGPU) - held[n.Name]
	}
	keys := make([]string, 0, len(p.placed))
	for key := range p.placed {
		keys = append(keys, key)
	}
	// Jobs that were let through keep their room; then first come, first served.
	sort.Slice(keys, func(a, b int) bool {
		x, y := p.placed[keys[a]], p.placed[keys[b]]
		if x.ready != y.ready {
			return x.ready
		}
		if !x.at.Equal(y.at) {
			return x.at.Before(y.at)
		}
		return keys[a] < keys[b]
	})
	var out []*v1.Pod
	for _, key := range keys {
		pl := p.placed[key]
		need := map[string]int{}
		var pods []*v1.Pod
		for _, pod := range groups[key].waiting() {
			if node, ok := pl.nodes[pod.UID]; ok {
				need[node] += pl.gpus
				pods = append(pods, pod)
			}
		}
		if !pl.ready {
			fits := true
			for node, gpus := range need {
				fits = fits && room[node] >= gpus
			}
			if !fits {
				continue
			}
			pl.ready, pl.readyAt = true, now
		}
		for node, gpus := range need {
			room[node] -= gpus
		}
		out = append(out, pods...)
	}
	return out
}

// forget drops placements that are done, whose pods are gone, or that took
// too long to bind.
func (p *planner) forget(groups map[string]*podGroup, now time.Time) {
	for key, pl := range p.placed {
		g := groups[key]
		if g == nil {
			delete(p.placed, key)
			continue
		}
		left := 0
		for _, pod := range g.waiting() {
			if _, ok := pl.nodes[pod.UID]; ok {
				left++
			}
		}
		if left == 0 || pl.ready && now.Sub(pl.readyAt) > p.args.bindTimeout() {
			delete(p.placed, key)
		}
	}
}

// job describes some pods of a group to the policy.
func (p *planner) job(g *podGroup, pods []*v1.Pod, id string) *model.Job {
	first := g.pods[0]
	per := PodGPUs(first)
	j := &model.Job{
		ID: id, Team: first.Namespace, GPUs: per * len(pods), PodGPUs: per, Gang: true,
		GPUType: first.Spec.NodeSelector[LabelGPUType], Submit: p.clock(g.queuedSince()),
		CPU: podRequest(first, v1.ResourceCPU) * float64(len(pods)), MemGB: podRequest(first, v1.ResourceMemory) / 1e9 * float64(len(pods)),
		Estimate: p.args.DefaultEstimateSeconds,
	}
	if first.Spec.Priority != nil {
		j.Priority = int(*first.Spec.Priority)
	}
	if e, err := time.ParseDuration(first.Annotations[AnnEstimate]); err == nil && e > 0 {
		j.Estimate = e.Seconds()
	}
	j.Duration = j.Estimate
	if n, err := strconv.Atoi(first.Annotations[AnnPreemptions]); err == nil {
		j.SetPreemptions(n)
	}
	return j
}

func (g *podGroup) size() int {
	if n, err := strconv.Atoi(g.pods[0].Annotations[AnnPods]); err == nil && n > 0 {
		return n
	}
	return 1
}

// check says what makes the group impossible to schedule, if anything.
func (g *podGroup) check() string {
	per := PodGPUs(g.pods[0])
	for _, pod := range g.pods {
		if PodGPUs(pod) != per {
			return fmt.Sprintf("the pods of job %s ask for different numbers of GPUs (%d and %d)", g.key, per, PodGPUs(pod))
		}
	}
	return ""
}

func (g *podGroup) queuedSince() time.Time {
	first := g.pods[0]
	if t, err := time.Parse(time.RFC3339, first.Annotations[AnnQueuedSince]); err == nil {
		return t
	}
	at := first.CreationTimestamp.Time
	for _, pod := range g.pods {
		if pod.CreationTimestamp.Time.Before(at) {
			at = pod.CreationTimestamp.Time
		}
	}
	return at
}

// started is when the last bound pod got its node.
func (g *podGroup) started(now time.Time) time.Time {
	var at time.Time
	for _, pod := range g.pods {
		for _, c := range pod.Status.Conditions {
			if c.Type == v1.PodScheduled && c.Status == v1.ConditionTrue && c.LastTransitionTime.After(at) {
				at = c.LastTransitionTime.Time
			}
		}
	}
	if at.IsZero() {
		return now
	}
	return at
}

func (p *planner) savedAt(g *podGroup) float64 {
	last := 0.0
	for _, pod := range g.pods {
		if t, err := time.Parse(time.RFC3339, pod.Annotations[AnnSavedAt]); err == nil {
			last = max(last, p.clock(t))
		}
	}
	return last
}

// gpusByNode counts the GPUs a job holds on each node the policy knows, both
// bound and, given a placement, on the way there.
func (g *podGroup) gpusByNode(index map[string]int, pl *placement) map[int]int {
	out := map[int]int{}
	for _, pod := range g.pods {
		node := pod.Spec.NodeName
		if node == "" && pl != nil {
			node = pl.nodes[pod.UID]
		}
		if i, ok := index[node]; ok {
			out[i] += PodGPUs(pod)
		}
	}
	return out
}

// JobKey is the namespace and job name of a pod.
func JobKey(pod *v1.Pod) string {
	if name := pod.Labels[LabelJob]; name != "" {
		return pod.Namespace + "/" + name
	}
	return pod.Namespace + "/" + pod.Name
}

// PodGPUs is the number of GPUs a pod asks for.
func PodGPUs(pod *v1.Pod) int { return int(podRequest(pod, ResourceGPU)) }

func podRequest(pod *v1.Pod, name v1.ResourceName) float64 {
	sum := resource.Quantity{}
	for i := range pod.Spec.Containers {
		if q, ok := pod.Spec.Containers[i].Resources.Requests[name]; ok {
			sum.Add(q)
		} else if q, ok := pod.Spec.Containers[i].Resources.Limits[name]; ok {
			sum.Add(q)
		}
	}
	return sum.AsApproximateFloat64()
}

func quantity(l v1.ResourceList, name v1.ResourceName) int {
	q := l[name]
	return int(q.Value())
}

// usable says whether new pods can go to a node.
func usable(n *v1.Node) bool {
	if n.Spec.Unschedulable || n.DeletionTimestamp != nil {
		return false
	}
	for _, t := range n.Spec.Taints {
		if strings.HasPrefix(t.Key, "node.kubernetes.io/") && t.Effect != v1.TaintEffectPreferNoSchedule {
			return false
		}
	}
	for _, c := range n.Status.Conditions {
		if c.Type == v1.NodeReady {
			return c.Status == v1.ConditionTrue
		}
	}
	return false
}
