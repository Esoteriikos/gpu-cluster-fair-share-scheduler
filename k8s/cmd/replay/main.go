// Command replay plays a slice of a public trace on a Kubernetes cluster: it
// writes the nodes, teams and quotas, submits every job as pods at its time,
// ends each job when it has run long enough, and measures how long jobs
// waited. The pods, the API server and the scheduler are real; the nodes are
// KWOK nodes, which accept pods without running their containers.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

// slice is the part of a trace to replay and the cluster to replay it on.
type slice struct {
	jobs    []*model.Job
	cluster *model.Cluster
	demand  float64
}

type sliceFlags struct {
	trace, cluster      *string
	fromDay, days, load *float64
}

func addSliceFlags(fs *flag.FlagSet) sliceFlags {
	return sliceFlags{
		trace:   fs.String("trace", "../traces/philly-jobs.csv.gz", "compact trace CSV"),
		cluster: fs.String("cluster", "../traces/philly-cluster.json", "cluster JSON"),
		fromDay: fs.Float64("from-day", 64, "first day of the trace to replay"),
		days:    fs.Float64("days", 1, "days to replay"),
		load:    fs.Float64("load", 3, "drop nodes until the GPU time these jobs need, spread over those days, is this share of capacity"),
	}
}

func (f sliceFlags) read() (*slice, error) {
	t, err := trace.Open(*f.trace)
	if err != nil {
		return nil, err
	}
	t = t.Window(*f.fromDay*86400, (*f.fromDay+*f.days)*86400, true)
	if len(t.Jobs) < 2 {
		return nil, fmt.Errorf("fewer than two jobs in that part of %s", *f.trace)
	}
	c, err := model.LoadCluster(*f.cluster)
	if err != nil {
		return nil, err
	}
	first, last := t.Jobs[0].Submit, t.Jobs[len(t.Jobs)-1].Submit
	demand := t.Stats().GPUHours * 3600 / (last - first)
	c = c.Shrink(int(demand / *f.load))
	largest := 0
	for _, n := range c.Nodes {
		largest = max(largest, n.GPUs)
	}
	for _, j := range t.Jobs {
		j.Submit -= first
		j.Team = "team-" + j.Team
		j.Estimate = j.Duration
		j.PodGPUs = podSize(j.GPUs, largest)
	}
	c.SetTeamsFromDemand(t.Demand(), t.Largest())
	return &slice{jobs: t.Jobs, cluster: c, demand: demand}, nil
}

// podSize splits a job into as few equal pods as fit on nodes of this size.
func podSize(gpus, node int) int {
	for size := min(gpus, node); size > 1; size-- {
		if gpus%size == 0 {
			return size
		}
	}
	return 1
}

func main() {
	commands := map[string]func([]string) error{"setup": setup, "run": run, "burst": burst}
	if len(os.Args) < 2 || commands[os.Args[1]] == nil {
		fmt.Fprintln(os.Stderr, "usage: replay setup|run|burst [flags]\n\n  setup  write the manifests for nodes, teams, quotas and the scheduler\n  run    submit the jobs and measure their waits\n  burst  submit many jobs at once and measure how fast they are bound")
		os.Exit(2)
	}
	if err := commands[os.Args[1]](os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
}
