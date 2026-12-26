package plugin

import (
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

var t0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

const scheduler = "gpusched"

func node(name string, gpus int) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"gpusched/rack": "r1"}},
		Status: v1.NodeStatus{
			Allocatable: v1.ResourceList{ResourceGPU: *resource.NewQuantity(int64(gpus), resource.DecimalSI)},
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
		},
	}
}

// jobPods makes the pods of a job, created at t0.
func jobPods(team, name string, pods, gpus int) []*v1.Pod {
	var out []*v1.Pod
	for i := range pods {
		id := fmt.Sprintf("%s-%d", name, i)
		out = append(out, &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: team, Name: id, UID: types.UID(team + "/" + id), CreationTimestamp: metav1.NewTime(t0),
				Labels: map[string]string{LabelJob: name}, Annotations: map[string]string{AnnPods: strconv.Itoa(pods), AnnEstimate: "10h"},
			},
			Spec: v1.PodSpec{SchedulerName: scheduler, Containers: []v1.Container{{Name: "main", Resources: v1.ResourceRequirements{
				Limits: v1.ResourceList{ResourceGPU: *resource.NewQuantity(int64(gpus), resource.DecimalSI)},
			}}}},
		})
	}
	return out
}

func bind(pod *v1.Pod, node string, at time.Time) {
	pod.Spec.NodeName = node
	pod.Status.Conditions = []v1.PodCondition{{Type: v1.PodScheduled, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)}}
}

func names(pods []*v1.Pod) []string {
	out := []string{}
	for _, p := range pods {
		out = append(out, p.Name)
	}
	sort.Strings(out)
	return out
}

func newTestPlanner(t *testing.T, args Args) *planner {
	t.Helper()
	if args.Teams == nil {
		args.Teams = []model.Team{{Name: "a", Quota: 4, Weight: .5}, {Name: "b", Quota: 4, Weight: .5}}
	}
	if err := args.setDefaults(); err != nil {
		t.Fatal(err)
	}
	p, err := newPlanner(args, scheduler)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func want(t *testing.T, what string, got []*v1.Pod, names_ ...string) {
	t.Helper()
	if names_ == nil {
		names_ = []string{}
	}
	if g := names(got); !reflect.DeepEqual(g, names_) {
		t.Errorf("%s: got %v, want %v", what, g, names_)
	}
}

func TestJobWaitsForAllItsPods(t *testing.T) {
	p := newTestPlanner(t, Args{})
	nodes := []*v1.Node{node("n1", 4), node("n2", 4)}
	pods := jobPods("a", "train", 2, 4)
	want(t, "one of two pods", p.round(nodes, pods[:1], t0).activate)
	want(t, "both pods", p.round(nodes, pods, t0).activate, "train-0", "train-1")
	pl := p.placed["a/train"]
	if pl.nodes["a/train-0"] != "n1" || pl.nodes["a/train-1"] != "n2" {
		t.Errorf("placed on %v", pl.nodes)
	}
	// Bound pods need nothing more.
	bind(pods[0], "n1", t0)
	want(t, "one bound", p.round(nodes, pods, t0).activate, "train-1")
	bind(pods[1], "n2", t0)
	want(t, "both bound", p.round(nodes, pods, t0).activate)
	if len(p.placed) != 0 {
		t.Errorf("placement kept after binding: %v", p.placed)
	}
}

// a holds all eight GPUs, four over its quota. b's job stops the one that
// saved its work, and starts only when those GPUs are free.
func TestPreemptionWaitsForGPUsToBeFree(t *testing.T) {
	p := newTestPlanner(t, Args{})
	nodes := []*v1.Node{node("n1", 4), node("n2", 4)}
	old, saved, b := jobPods("a", "old", 1, 4), jobPods("a", "saved", 1, 4), jobPods("b", "new", 1, 4)
	now := t0.Add(5 * time.Hour)
	bind(old[0], "n1", t0)
	bind(saved[0], "n2", t0)
	saved[0].Annotations[AnnSavedAt] = now.Add(-time.Minute).Format(time.RFC3339)
	b[0].CreationTimestamp = metav1.NewTime(now)
	pods := append(append(old, saved...), b...)
	d := p.round(nodes, pods, now)
	want(t, "stopped", d.stop, "saved-0")
	want(t, "let through too early", d.activate)

	del := metav1.NewTime(now)
	saved[0].DeletionTimestamp = &del
	d = p.round(nodes, pods, now.Add(time.Second))
	want(t, "stopped again", d.stop)
	want(t, "let through while the pod shuts down", d.activate)

	d = p.round(nodes, append(old, b...), now.Add(2*time.Second))
	want(t, "let through", d.activate, "new-0")
	if got := p.placed["b/new"].nodes["b/new-0"]; got != "n2" {
		t.Errorf("placed on %q, want n2", got)
	}
}

// After a restart of the scheduler, or when a pod was replaced, part of a job
// runs and part waits. The waiting part is placed on its own.
func TestRestOfAPartlyRunningJob(t *testing.T) {
	p := newTestPlanner(t, Args{})
	pods := jobPods("a", "train", 2, 2)
	bind(pods[0], "n1", t0)
	other := jobPods("b", "x", 1, 2)
	bind(other[0], "n1", t0)
	d := p.round([]*v1.Node{node("n1", 4), node("n2", 4)}, append(pods, other...), t0.Add(time.Minute))
	want(t, "let through", d.activate, "train-1")
	if got := p.placed["a/train"].nodes["a/train-1"]; got != "n2" {
		t.Errorf("placed on %q, want n2", got)
	}
}

func TestJobIsPlannedAgainWhenBindingFails(t *testing.T) {
	p := newTestPlanner(t, Args{BindTimeoutSeconds: 30})
	n1, n2 := node("n1", 4), node("n2", 4)
	pods := jobPods("a", "train", 1, 4)
	want(t, "first try", p.round([]*v1.Node{n1, n2}, pods, t0).activate, "train-0")
	first := p.placed["a/train"].nodes["a/train-0"]
	n1.Spec.Unschedulable = true
	p.round([]*v1.Node{n1, n2}, pods, t0.Add(29*time.Second))
	if got := p.placed["a/train"].nodes["a/train-0"]; got != first {
		t.Errorf("moved to %q before the timeout", got)
	}
	want(t, "second try", p.round([]*v1.Node{n1, n2}, pods, t0.Add(31*time.Second)).activate, "train-0")
	if got := p.placed["a/train"].nodes["a/train-0"]; got != "n2" {
		t.Errorf("placed on %q, want n2", got)
	}
}

func TestOnlyFreeHealthyNodesAreUsed(t *testing.T) {
	down, drained, tainted, full, good := node("n1", 4), node("n2", 4), node("n3", 4), node("n4", 4), node("n5", 4)
	down.Status.Conditions[0].Status = v1.ConditionUnknown
	drained.Spec.Unschedulable = true
	tainted.Spec.Taints = []v1.Taint{{Key: "node.kubernetes.io/unreachable", Effect: v1.TaintEffectNoExecute}}
	foreign := jobPods("other", "x", 1, 1)
	foreign[0].Spec.SchedulerName = "default-scheduler"
	bind(foreign[0], "n4", t0)
	p := newTestPlanner(t, Args{})
	pods := jobPods("a", "train", 1, 4)
	p.round([]*v1.Node{down, drained, tainted, full, good}, append(pods, foreign...), t0)
	if pl := p.placed["a/train"]; pl == nil || pl.nodes["a/train-0"] != "n5" {
		t.Errorf("placement %+v, want n5", pl)
	}
}

func TestUnevenPodsAreReported(t *testing.T) {
	p := newTestPlanner(t, Args{})
	pods := append(jobPods("a", "train", 2, 2)[:1], jobPods("a", "train", 2, 4)[1:]...)
	d := p.round([]*v1.Node{node("n1", 8)}, pods, t0)
	if len(d.problems) != 1 || len(d.activate) != 0 {
		t.Errorf("problems %v, activated %v", d.problems, names(d.activate))
	}
}

func TestArgs(t *testing.T) {
	for _, bad := range []Args{{Policy: "nope"}, {Teams: []model.Team{{Name: "a", Quota: 1}}}} {
		if bad.setDefaults() == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
}

// One round over a full cluster with a backlog: 5,000 nodes of 8 GPUs, 20,000
// running pods and 2,000 waiting ones.
func BenchmarkRound(b *testing.B) {
	args := Args{Teams: []model.Team{{Name: "a", Quota: 20000, Weight: .5}, {Name: "b", Quota: 20000, Weight: .5}}}
	if err := args.setDefaults(); err != nil {
		b.Fatal(err)
	}
	var nodes []*v1.Node
	var pods []*v1.Pod
	for i := range 5000 {
		nodes = append(nodes, node(fmt.Sprintf("n%05d", i), 8))
		for k := range 4 {
			p := jobPods([]string{"a", "b"}[i%2], fmt.Sprintf("run-%d-%d", i, k), 1, 2)
			bind(p[0], nodes[i].Name, t0)
			pods = append(pods, p...)
		}
	}
	for i := range 2000 {
		pods = append(pods, jobPods([]string{"a", "b"}[i%2], fmt.Sprintf("wait-%d", i), 1, 2)...)
	}
	p, err := newPlanner(args, scheduler)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		p.round(nodes, pods, t0.Add(time.Hour))
	}
}
