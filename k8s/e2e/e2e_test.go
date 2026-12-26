//go:build e2e

// Package e2e tests the scheduler on a kind cluster with real kubelets. Run
// scripts/e2e.sh, which makes the cluster: four workers that advertise four
// nvidia.com/gpu each, teams a and b with a quota of eight, and a scheduler
// for which one second counts as a minute.
package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/k8s/plugin"
)

type env struct {
	*testing.T
	ctx    context.Context
	client kubernetes.Interface
}

func start(t *testing.T) *env {
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{T: t, ctx: context.Background(), client: cs}
	t.Cleanup(func() {
		for _, ns := range []string{"a", "b"} {
			grace := int64(0)
			_ = cs.CoreV1().Pods(ns).DeleteCollection(e.ctx, metav1.DeleteOptions{GracePeriodSeconds: &grace}, metav1.ListOptions{})
		}
		e.within(time.Minute, "all pods to be gone", func() bool { return len(e.pods("a", ""))+len(e.pods("b", "")) == 0 })
	})
	return e
}

func (e *env) within(d time.Duration, what string, ok func() bool) {
	e.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if ok() {
			return
		}
	}
	for _, ns := range []string{"a", "b"} {
		for _, p := range e.pods(ns, "") {
			e.Logf("%s/%s on %q: %s, deleted %v, %v", ns, p.Name, p.Spec.NodeName, p.Status.Phase, p.DeletionTimestamp, p.Status.Conditions)
		}
	}
	e.Fatalf("waited %s for %s", d, what)
}

// never checks that something stays false for a while.
func (e *env) never(d time.Duration, what string, bad func() bool) {
	e.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if bad() {
			e.Fatal(what)
		}
	}
}

func (e *env) pods(ns, job string) []v1.Pod {
	o := metav1.ListOptions{}
	if job != "" {
		o.LabelSelector = plugin.LabelJob + "=" + job
	}
	l, err := e.client.CoreV1().Pods(ns).List(e.ctx, o)
	if err != nil {
		e.Fatal(err)
	}
	return l.Items
}

func (e *env) running(ns, job string) int {
	n := 0
	for _, p := range e.pods(ns, job) {
		if p.Status.Phase == v1.PodRunning && p.DeletionTimestamp == nil {
			n++
		}
	}
	return n
}

func (e *env) bound(ns, job string) int {
	n := 0
	for _, p := range e.pods(ns, job) {
		if p.Spec.NodeName != "" {
			n++
		}
	}
	return n
}

func (e *env) createPod(ns, job string, i, pods, gpus int) {
	e.Helper()
	grace, now := int64(1), int64(0)
	req := v1.ResourceList{plugin.ResourceGPU: *resource.NewQuantity(int64(gpus), resource.DecimalSI)}
	_, err := e.client.CoreV1().Pods(ns).Create(e.ctx, &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: fmt.Sprintf("%s-%d-", job, i), Labels: map[string]string{plugin.LabelJob: job},
			Annotations: map[string]string{plugin.AnnPods: strconv.Itoa(pods), plugin.AnnEstimate: "10h"},
		},
		Spec: v1.PodSpec{
			SchedulerName: "gpusched", TerminationGracePeriodSeconds: &grace,
			// Leave a dead node at once instead of after five minutes.
			Tolerations: []v1.Toleration{
				{Key: "node.kubernetes.io/unreachable", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoExecute, TolerationSeconds: &now},
				{Key: "node.kubernetes.io/not-ready", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoExecute, TolerationSeconds: &now},
			},
			Containers: []v1.Container{{Name: "main", Image: "registry.k8s.io/pause:3.10", Resources: v1.ResourceRequirements{Limits: req}}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		e.Fatal(err)
	}
}

func (e *env) submit(ns, job string, pods, gpus int) {
	e.Helper()
	for i := range pods {
		e.createPod(ns, job, i, pods, gpus)
	}
}

func (e *env) end(ns, job string) {
	e.Helper()
	if err := e.client.CoreV1().Pods(ns).DeleteCollection(e.ctx, metav1.DeleteOptions{}, metav1.ListOptions{LabelSelector: plugin.LabelJob + "=" + job}); err != nil {
		e.Fatal(err)
	}
}

func command(t *testing.T, name string, args ...string) {
	t.Helper()
	if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
}

// Two jobs need 12 of 16 GPUs each. The second must not take the four that
// are free: it would hold them without being able to start.
func TestPodsOfAJobStartTogether(t *testing.T) {
	e := start(t)
	e.submit("a", "first", 3, 4)
	e.within(time.Minute, "the first job to run", func() bool { return e.running("a", "first") == 3 })
	e.submit("b", "second", 3, 4)
	e.never(10*time.Second, "part of the second job was bound", func() bool { return e.bound("b", "second") > 0 })
	e.submit("b", "small", 1, 4)
	e.within(time.Minute, "a job that fits beside it to run", func() bool { return e.running("b", "small") == 1 })
	e.end("b", "small")
	e.end("a", "first")
	e.within(time.Minute, "the second job to run", func() bool { return e.running("b", "second") == 3 })
}

// Team a borrows the whole cluster. When b wants GPUs of its quota, the job
// that just saved its work makes room, and the others keep running.
func TestQuotaComesBackFromTheJobThatSavedItsWork(t *testing.T) {
	e := start(t)
	for i := range 4 {
		e.submit("a", fmt.Sprintf("a%d", i), 1, 4)
	}
	e.within(time.Minute, "team a to fill the cluster", func() bool { return e.running("a", "") == 4 })
	time.Sleep(65 * time.Second) // over an hour of work each, more than a victim may lose
	e.submit("b", "b0", 1, 4)
	e.never(5*time.Second, "a job was stopped although it would lose over an hour of work", func() bool { return e.running("a", "") < 4 })
	saved := e.pods("a", "a2")[0]
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, plugin.AnnSavedAt, time.Now().Format(time.RFC3339Nano))
	if _, err := e.client.CoreV1().Pods("a").Patch(e.ctx, saved.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	e.within(time.Minute, "team b to get its GPUs", func() bool { return e.running("b", "b0") == 1 })
	if n := len(e.pods("a", "a2")); n != 0 {
		t.Errorf("the job that saved its work still has %d pods", n)
	}
	if n := e.running("a", ""); n != 3 {
		t.Errorf("%d jobs of team a run, want 3", n)
	}
}

// Killing the scheduler loses nothing: running jobs stay where they are and
// waiting ones start under the new one.
func TestSchedulerRestart(t *testing.T) {
	e := start(t)
	e.submit("a", "running", 3, 4)
	e.within(time.Minute, "the first job to run", func() bool { return e.running("a", "running") == 3 })
	before := map[types.UID]string{}
	for _, p := range e.pods("a", "running") {
		before[p.UID] = p.Spec.NodeName
	}
	e.submit("b", "waiting", 2, 4)
	command(t, "kubectl", "-n", "kube-system", "delete", "pod", "-l", "app=gpusched", "--grace-period=0", "--force")
	command(t, "kubectl", "-n", "kube-system", "rollout", "status", "deploy/gpusched", "--timeout=90s")
	e.never(5*time.Second, "part of the waiting job was bound", func() bool { return e.bound("b", "waiting") > 0 })
	for _, p := range e.pods("a", "running") {
		if before[p.UID] != p.Spec.NodeName || p.Status.Phase != v1.PodRunning {
			t.Errorf("pod %s changed: on %s, %s", p.Name, p.Spec.NodeName, p.Status.Phase)
		}
	}
	e.end("a", "running")
	e.within(time.Minute, "the waiting job to run", func() bool { return e.running("b", "waiting") == 2 })
}

// A worker dies under a job of two pods. Its owner replaces the lost pod, and
// the scheduler puts the new one on a node that works, next to the pod that
// kept running.
func TestNodeFailure(t *testing.T) {
	e := start(t)
	e.submit("a", "train", 2, 4)
	e.within(time.Minute, "the job to run", func() bool { return e.running("a", "train") == 2 })
	dead := e.pods("a", "train")[0]
	alive := e.pods("a", "train")[1]
	command(t, "docker", "stop", "-t", "0", dead.Spec.NodeName)
	t.Cleanup(func() {
		command(t, "docker", "start", dead.Spec.NodeName)
		command(t, "kubectl", "wait", "--for=condition=Ready", "node/"+dead.Spec.NodeName, "--timeout=120s")
	})
	stopped := time.Now()
	e.within(3*time.Minute, "Kubernetes to give up on the pod", func() bool {
		for _, p := range e.pods("a", "train") {
			if p.UID == dead.UID {
				return p.DeletionTimestamp != nil
			}
		}
		return true
	})
	t.Logf("pod given up %s after its node died", time.Since(stopped).Round(time.Second))
	grace := int64(0)
	_ = e.client.CoreV1().Pods("a").Delete(e.ctx, dead.Name, metav1.DeleteOptions{GracePeriodSeconds: &grace})
	replaced := time.Now()
	e.createPod("a", "train", 0, 2, 4)
	e.within(time.Minute, "the job to be whole again", func() bool { return e.running("a", "train") == 2 })
	t.Logf("replacement running after %s", time.Since(replaced).Round(100*time.Millisecond))
	for _, p := range e.pods("a", "train") {
		if p.Spec.NodeName == dead.Spec.NodeName {
			t.Errorf("pod %s was put on the dead node", p.Name)
		}
		if p.UID == alive.UID && p.Spec.NodeName != alive.Spec.NodeName {
			t.Errorf("the pod that kept running moved")
		}
	}
}
