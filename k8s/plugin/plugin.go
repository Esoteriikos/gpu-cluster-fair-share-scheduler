package plugin

import (
	"context"
	"fmt"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// Name of the plugin in the scheduler configuration.
const Name = "FairShare"

// Plugin connects a planner to the scheduling framework.
//
//	PreEnqueue  holds a pod back until the policy has started its job
//	PreFilter   allows only the node the policy chose
//	Reserve, Permit  bind the pods of a job together or not at all
type Plugin struct {
	handle fwk.Handle
	pods   corelisters.PodLister
	nodes  corelisters.NodeLister
	wake   chan struct{}

	mu      sync.Mutex
	planner *planner
}

var (
	_ fwk.PreEnqueuePlugin  = &Plugin{}
	_ fwk.EnqueueExtensions = &Plugin{}
	_ fwk.PreFilterPlugin   = &Plugin{}
	_ fwk.ReservePlugin     = &Plugin{}
	_ fwk.PermitPlugin      = &Plugin{}
)

// New is the plugin's factory.
func New(ctx context.Context, obj runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
	var args Args
	if err := frameworkruntime.DecodeInto(obj, &args); err != nil {
		return nil, fmt.Errorf("%s: %w", Name, err)
	}
	if err := args.setDefaults(); err != nil {
		return nil, fmt.Errorf("%s: %w", Name, err)
	}
	pl, err := newPlanner(args, h.ProfileName())
	if err != nil {
		return nil, err
	}
	core := h.SharedInformerFactory().Core().V1()
	p := &Plugin{handle: h, pods: core.Pods().Lister(), nodes: core.Nodes().Lister(), wake: make(chan struct{}, 1), planner: pl}
	poke := cache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { p.poke() },
		UpdateFunc: func(any, any) { p.poke() },
		DeleteFunc: func(any) { p.poke() },
	}
	var synced []cache.InformerSynced
	for _, inf := range []cache.SharedIndexInformer{core.Pods().Informer(), core.Nodes().Informer()} {
		reg, err := inf.AddEventHandler(poke)
		if err != nil {
			return nil, err
		}
		synced = append(synced, reg.HasSynced)
	}
	go p.run(ctx, synced)
	return p, nil
}

// Name implements the framework's Plugin.
func (p *Plugin) Name() string { return Name }

func (p *Plugin) poke() {
	select {
	case p.wake <- struct{}{}:
	default: // a round is due already
	}
}

// run plans after every change, and once a second because waits and
// reservations also move with time.
func (p *Plugin) run(ctx context.Context, synced []cache.InformerSynced) {
	if !cache.WaitForCacheSync(ctx.Done(), synced...) {
		return
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-p.wake:
			// Pods of a job arrive one by one; let a few come in.
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
		p.plan(ctx)
	}
}

func (p *Plugin) plan(ctx context.Context) {
	log := klog.FromContext(ctx).WithName(Name)
	pods, err := p.pods.List(labels.Everything())
	if err != nil {
		log.Error(err, "listing pods")
		return
	}
	nodes, err := p.nodes.List(labels.Everything())
	if err != nil {
		log.Error(err, "listing nodes")
		return
	}
	p.mu.Lock()
	d := p.planner.round(nodes, pods, time.Now())
	p.mu.Unlock()

	for pod, why := range d.problems {
		log.Info("cannot schedule job", "pod", klog.KObj(pod), "reason", why)
	}
	for _, pod := range d.stop {
		log.Info("stopping pod for a team below its quota", "pod", klog.KObj(pod))
		p.handle.EventRecorder().Eventf(pod, nil, v1.EventTypeNormal, "Preempted", "Preempting", "Stopped so that a team below its quota gets its share")
		err := p.handle.ClientSet().CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(pod.UID))})
		if err != nil && !apierrors.IsNotFound(err) {
			log.Error(err, "stopping pod", "pod", klog.KObj(pod))
		}
	}
	if len(d.activate) > 0 {
		m := make(map[string]*v1.Pod, len(d.activate))
		for _, pod := range d.activate {
			m[pod.Namespace+"/"+pod.Name] = pod
		}
		p.handle.Activate(log, m)
	}
}

// placementOf is the placement a pod belongs to and its node, if its job has
// been started and the GPUs are free. The caller holds the lock.
func (p *Plugin) placementOf(pod *v1.Pod) (*placement, string) {
	pl := p.planner.placed[JobKey(pod)]
	if pl == nil || !pl.ready {
		return nil, ""
	}
	node, ok := pl.nodes[pod.UID]
	if !ok {
		return nil, ""
	}
	return pl, node
}

// PreEnqueue implements fwk.PreEnqueuePlugin.
func (p *Plugin) PreEnqueue(_ context.Context, pod *v1.Pod) *fwk.Status {
	if PodGPUs(pod) == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if pl, _ := p.placementOf(pod); pl == nil {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "waiting for its job's turn")
	}
	return nil
}

// EventsToRegister implements fwk.EnqueueExtensions. No event makes a held
// pod schedulable; the planner activates it.
func (p *Plugin) EventsToRegister(context.Context) ([]fwk.ClusterEventWithHint, error) {
	return nil, nil
}

// PreFilter implements fwk.PreFilterPlugin.
func (p *Plugin) PreFilter(_ context.Context, _ fwk.CycleState, pod *v1.Pod, _ []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	if PodGPUs(pod) == 0 {
		return nil, fwk.NewStatus(fwk.Skip)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	pl, node := p.placementOf(pod)
	if pl == nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "waiting for its job's turn")
	}
	return &fwk.PreFilterResult{NodeNames: sets.New(node)}, nil
}

// PreFilterExtensions implements fwk.PreFilterPlugin.
func (p *Plugin) PreFilterExtensions() fwk.PreFilterExtensions { return nil }

// Reserve implements fwk.ReservePlugin.
func (p *Plugin) Reserve(_ context.Context, _ fwk.CycleState, pod *v1.Pod, node string) *fwk.Status {
	if PodGPUs(pod) == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	pl, want := p.placementOf(pod)
	if pl == nil || want != node {
		return fwk.NewStatus(fwk.Unschedulable, "its job was planned again")
	}
	pl.reserved[pod.UID] = true
	return nil
}

// Unreserve implements fwk.ReservePlugin. One pod that cannot be bound sends
// the whole job back to the queue.
func (p *Plugin) Unreserve(_ context.Context, _ fwk.CycleState, pod *v1.Pod, _ string) {
	if PodGPUs(pod) == 0 {
		return
	}
	p.mu.Lock()
	var others []types.UID
	if pl, _ := p.placementOf(pod); pl != nil {
		for uid := range pl.reserved {
			if uid != pod.UID {
				others = append(others, uid)
			}
		}
		delete(p.planner.placed, JobKey(pod))
	}
	p.mu.Unlock()
	for _, uid := range others {
		p.handle.RejectWaitingPod(uid)
	}
	p.poke()
}

// Permit implements fwk.PermitPlugin. The last pod of a job lets the others go.
func (p *Plugin) Permit(_ context.Context, _ fwk.CycleState, pod *v1.Pod, _ string) (*fwk.Status, time.Duration) {
	if PodGPUs(pod) == 0 {
		return nil, 0
	}
	p.mu.Lock()
	pl, _ := p.placementOf(pod)
	if pl == nil {
		p.mu.Unlock()
		return fwk.NewStatus(fwk.Unschedulable, "its job was planned again"), 0
	}
	if len(pl.reserved) < len(pl.nodes) {
		p.mu.Unlock()
		return fwk.NewStatus(fwk.Wait), p.planner.args.bindTimeout()
	}
	var others []types.UID
	for uid := range pl.reserved {
		if uid != pod.UID {
			others = append(others, uid)
		}
	}
	p.mu.Unlock()
	for _, uid := range others {
		if w := p.handle.GetWaitingPod(uid); w != nil {
			w.Allow(Name)
		}
	}
	return nil, 0
}
