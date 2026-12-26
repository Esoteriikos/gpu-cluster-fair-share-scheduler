package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/k8s/plugin"
)

func setup(args []string) error {
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	sf := addSliceFlags(fs)
	out := fs.String("out", "gen", "directory for the manifests")
	scale := fs.Float64("time-scale", 120, "trace seconds per second")
	policy := fs.String("policy", "fair", "policy of the plugin, or none for the same scheduler without the plugin")
	nodes := fs.Int("nodes", 0, "write this many 8-GPU nodes and four equal teams instead of the trace's cluster, for burst")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var c *model.Cluster
	if *nodes > 0 {
		c = model.UniformCluster("burst", *nodes, 8, "", 16, model.Defaults{})
		for i := range 4 {
			c.Teams = append(c.Teams, model.Team{Name: fmt.Sprintf("team-%d", i), Quota: *nodes * 2, Weight: .25})
		}
	} else {
		s, err := sf.read()
		if err != nil {
			return err
		}
		c = s.cluster
		fmt.Printf("%d jobs, %d nodes, %d GPUs, %d teams\n", len(s.jobs), len(c.Nodes), c.TotalGPUs(), len(c.Teams))
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	cfg, err := schedulerConfig(plugin.Args{Policy: *policy, Teams: c.Teams, TimeScale: *scale})
	if err != nil {
		return err
	}
	for name, text := range map[string]string{
		"nodes.yaml": nodeManifests(c), "namespaces.yaml": namespaces(c), "quotas.yaml": quotas(c), "kueue.yaml": kueue(c), "scheduler-config.yaml": cfg,
	} {
		if err := os.WriteFile(filepath.Join(*out, name), []byte(text), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func join(docs []string) string { return strings.Join(docs, "---\n") }

func nodeManifests(c *model.Cluster) string {
	var docs []string
	for _, n := range c.Nodes {
		amounts := fmt.Sprintf("{cpu: \"96\", memory: 768Gi, pods: \"110\", %s: \"%d\"}", plugin.ResourceGPU, n.GPUs)
		docs = append(docs, fmt.Sprintf(`apiVersion: v1
kind: Node
metadata:
  name: %[1]s
  annotations: {kwok.x-k8s.io/node: fake}
  labels: {kubernetes.io/hostname: %[1]s, kubernetes.io/os: linux, gpusched/pool: gpu, gpusched/rack: "%[2]s"}
spec:
  taints: [{key: kwok.x-k8s.io/node, value: fake, effect: NoSchedule}]
status:
  allocatable: %[3]s
  capacity: %[3]s
`, strings.ToLower(n.ID), n.Rack, amounts))
	}
	return join(docs)
}

func namespaces(c *model.Cluster) string {
	var docs []string
	for _, t := range c.Teams {
		docs = append(docs, fmt.Sprintf("apiVersion: v1\nkind: Namespace\nmetadata: {name: %[1]s, labels: {gpusched/team: %[1]s}}\n", t.Name))
	}
	return join(docs)
}

// quotas are for the default scheduler: a hard limit per namespace.
func quotas(c *model.Cluster) string {
	var docs []string
	for _, t := range c.Teams {
		docs = append(docs, fmt.Sprintf(`apiVersion: v1
kind: ResourceQuota
metadata: {name: gpus, namespace: %s}
spec: {hard: {requests.%s: "%d"}}
`, t.Name, plugin.ResourceGPU, t.Quota))
	}
	return join(docs)
}

// kueue gives every team a queue with its quota in one cohort, so that teams
// borrow from each other and take their quota back, with nodes chosen by
// Kueue's topology-aware scheduling.
func kueue(c *model.Cluster) string {
	docs := []string{`apiVersion: kueue.x-k8s.io/v1beta2
kind: Topology
metadata: {name: racks}
spec:
  levels: [{nodeLabel: gpusched/rack}, {nodeLabel: kubernetes.io/hostname}]
`, `apiVersion: kueue.x-k8s.io/v1beta2
kind: ResourceFlavor
metadata: {name: gpu}
spec:
  nodeLabels: {gpusched/pool: gpu}
  topologyName: racks
`}
	for _, t := range c.Teams {
		docs = append(docs, fmt.Sprintf(`apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata: {name: %[1]s}
spec:
  cohortName: cluster
  queueingStrategy: BestEffortFIFO
  namespaceSelector: {matchLabels: {gpusched/team: %[1]s}}
  fairSharing: {weight: "%[4]d"}
  preemption: {reclaimWithinCohort: Any, withinClusterQueue: Never}
  resourceGroups:
  - coveredResources: [%[2]s]
    flavors:
    - name: gpu
      resources: [{name: %[2]s, nominalQuota: %[3]d}]
`, t.Name, plugin.ResourceGPU, t.Quota, max(1, int(t.Weight*1000))), fmt.Sprintf(`apiVersion: kueue.x-k8s.io/v1beta2
kind: LocalQueue
metadata: {name: gpus, namespace: %[1]s}
spec: {clusterQueue: %[1]s}
`, t.Name))
	}
	return join(docs)
}

func schedulerConfig(a plugin.Args) (string, error) {
	b, err := json.Marshal(a)
	if err != nil {
		return "", err
	}
	plugins := fmt.Sprintf(`
      plugins:
        multiPoint:
          enabled: [{name: %[1]s}]
        postFilter:
          disabled: [{name: DefaultPreemption}]
      pluginConfig:
      - name: %[1]s
        args: %[2]s`, plugin.Name, b)
	if a.Policy == "none" {
		plugins = ""
	}
	return fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata: {name: gpusched-config, namespace: kube-system}
data:
  config.yaml: |
    apiVersion: kubescheduler.config.k8s.io/v1
    kind: KubeSchedulerConfiguration
    leaderElection: {leaderElect: false}
    clientConnection: {qps: 500, burst: 1000}
    profiles:
    - schedulerName: gpusched%s
`, plugins), nil
}
