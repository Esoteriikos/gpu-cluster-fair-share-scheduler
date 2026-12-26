package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

func runSimulate(args []string) error {
	fs := flag.NewFlagSet("simulate", flag.ContinueOnError)
	tracePath := fs.String("trace", "", "compact trace CSV (.gz ok); required")
	clusterPath := fs.String("cluster", "", "cluster JSON; default: a cluster sized to the trace with quotas from demand")
	schedName := fs.String("scheduler", "all", "scheduler preset or \"all\": "+strings.Join(sched.PresetNames(), ", "))
	out := fs.String("out", "", "write metrics JSON here (one array)")
	days := fs.Float64("days", 0, "only simulate jobs submitted in the first N days")
	maxJobs := fs.Int("max-jobs", 0, "only simulate the first N jobs")
	gpus := fs.Int("gpus", 0, "when no cluster file: total GPUs (default: sized so mean demand is 70% of capacity)")
	gpusPerNode := fs.Int("gpus-per-node", 8, "when no cluster file: GPUs per node")
	estSigma := fs.Float64("estimate-sigma", 0, "log-normal error on duration estimates (0 = exact)")
	idle := fs.Bool("idle", false, "turn on the synthetic allocated-but-idle model and detector")
	reclaim := fs.String("reclaim", "over-quota", "idle reclaim policy: none, over-quota, backlog")
	idleFrac := fs.Float64("idle-frac", 0.2, "fraction of long jobs that go idle once")
	seed := fs.Int64("seed", 1, "random seed for estimates and idle model")
	aging := fs.Float64("aging", 0.02, "DRF aging per hour waited, in share units")
	quiet := fs.Bool("quiet", false, "print only the summary table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *tracePath == "" {
		fs.Usage()
		return fmt.Errorf("--trace is required")
	}
	t, err := trace.Open(*tracePath)
	if err != nil {
		return err
	}
	if *days > 0 {
		t = t.Window(0, *days*86400, false)
	}
	if *maxJobs > 0 && *maxJobs < len(t.Jobs) {
		t.Jobs = t.Jobs[:*maxJobs]
	}
	var c *model.Cluster
	if *clusterPath != "" {
		c, err = model.LoadCluster(*clusterPath)
		if err != nil {
			return err
		}
	} else {
		c = autoCluster(t, *gpus, *gpusPerNode)
	}
	st := t.Stats()
	if !*quiet {
		fmt.Printf("trace %s: %d jobs, %d teams, %.0f GPU-hours, %.1f days, largest job %d GPUs\n", *tracePath, st.Jobs, st.Teams, st.GPUHours, st.SpanDays, st.MaxGPUs)
		fmt.Printf("cluster %s: %d nodes, %d GPUs, %d teams\n", c.Name, len(c.Nodes), c.TotalGPUs(), len(c.Teams))
	}
	opts := sim.DefaultOptions()
	opts.EstimateSigma = *estSigma
	opts.Seed = *seed
	opts.Idle.Enabled = *idle
	opts.Idle.Reclaim = *reclaim
	opts.Idle.IdleFrac = *idleFrac

	var names []string
	if *schedName == "all" {
		names = sched.PresetNames()
	} else {
		names = strings.Split(*schedName, ",")
	}
	var results []*sim.Metrics
	for _, name := range names {
		po, err := sched.Preset(strings.TrimSpace(name))
		if err != nil {
			return err
		}
		po.AgingPerHour = *aging
		// Each run gets its own copy of the jobs: the simulator mutates them.
		run := cloneTrace(t)
		started := time.Now()
		m, err := sim.Run(c, run, sched.New(po), opts)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if !*quiet {
			fmt.Printf("ran %-26s in %s\n", name, time.Since(started).Round(time.Millisecond))
		}
		results = append(results, m)
	}
	fmt.Println()
	printSummary(os.Stdout, results)
	if !*quiet && len(results) > 0 {
		fmt.Println()
		printTeams(os.Stdout, results)
	}
	if *out != "" {
		if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
			return err
		}
		b, err := json.MarshalIndent(results, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			return err
		}
		if !*quiet {
			fmt.Printf("\nwrote %s\n", *out)
		}
	}
	return nil
}

func cloneTrace(t *trace.Trace) *trace.Trace {
	out := &trace.Trace{Source: t.Source, Jobs: make([]*model.Job, len(t.Jobs))}
	for i, j := range t.Jobs {
		c := *j
		out.Jobs[i] = &c
	}
	return out
}

// autoCluster sizes a uniform cluster so the trace's mean demand is 70% of
// capacity, and sets quotas from demand.
func autoCluster(t *trace.Trace, gpus, perNode int) *model.Cluster {
	if gpus <= 0 {
		st := t.Stats()
		span := t.Span()
		if span <= 0 {
			span = 1
		}
		meanDemand := st.GPUHours * 3600 / span
		gpus = int(meanDemand/0.7 + 0.5)
		if gpus < perNode {
			gpus = perNode
		}
		gpus = (gpus + perNode - 1) / perNode * perNode
	}
	c := model.UniformCluster("auto", gpus/perNode, perNode, "", 16, model.Defaults{})
	c.Source = "sized from trace demand"
	c.SetTeamsFromDemand(t.Demand())
	return c
}

func printSummary(w io.Writer, rs []*sim.Metrics) {
	fmt.Fprintf(w, "%-26s %9s %9s %8s %7s %6s %7s %7s %7s %8s %6s\n",
		"scheduler", "wait p50", "wait p95", "fair sd", "jain", "starve", "util", "busy", "frag", "preempt", "lost h")
	for _, m := range rs {
		fmt.Fprintf(w, "%-26s %8.1fm %8.1fm %8.3f %7.3f %6d %6.1f%% %6.1f%% %6.1f%% %8d %6.0f\n",
			m.Scheduler, m.WaitP50Min, m.WaitP95Min, m.FairnessDeviation, m.FairnessJain, m.Starved,
			m.UtilAllocated*100, m.UtilBusy*100, m.FragmentationFree*100, m.Preemptions, m.LostGPUHours)
	}
	if len(rs) > 0 {
		m := rs[0]
		fmt.Fprintf(w, "\n%d jobs, %d GPUs, trace span %.1f days; wait = queue wait, fair sd = time-averaged std dev of weighted dominant shares among teams with a backlog (contended %.0f%% of the time)\n",
			m.Jobs, m.GPUs, m.TraceSpanH/24, m.ContendedFraction*100)
		for _, r := range rs {
			if r.NeverStarted > 0 || r.Dropped > 0 {
				fmt.Fprintf(w, "%-26s %d jobs never started, %d dropped as larger than the cluster\n", r.Scheduler, r.NeverStarted, r.Dropped)
			}
		}
		if m.Reclaims > 0 || m.Settings.Idle.Enabled {
			for _, r := range rs {
				fmt.Fprintf(w, "%-26s idle: %d detections, %d reclaims (%d false), %.0f GPU-hours recovered of %.0f idle\n",
					r.Scheduler, r.IdleDetections, r.Reclaims, r.FalseReclaims, r.RecoveredGPUHours, r.IdleGPUHours)
			}
		}
	}
}

func printTeams(w io.Writer, rs []*sim.Metrics) {
	fmt.Fprintf(w, "per team (wait p50 / p95 in minutes, starvation events):\n")
	fmt.Fprintf(w, "%-12s %6s %6s", "team", "quota", "jobs")
	for _, m := range rs {
		fmt.Fprintf(w, " | %-20s", short(m.Scheduler))
	}
	fmt.Fprintln(w)
	if len(rs) == 0 {
		return
	}
	for i, tm := range rs[0].Teams {
		fmt.Fprintf(w, "%-12s %6d %6d", short(tm.Team), tm.Quota, tm.Jobs)
		for _, m := range rs {
			if i < len(m.Teams) {
				t := m.Teams[i]
				fmt.Fprintf(w, " | %7.0f %7.0f %4d", t.WaitP50Min, t.WaitP95Min, t.Starved)
			}
		}
		fmt.Fprintln(w)
	}
}

func short(s string) string {
	s = strings.ReplaceAll(s, "drf-topo-backfill-preempt", "drf-topo-bf-preempt")
	if len(s) > 20 {
		return s[:20]
	}
	return s
}

func runGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ContinueOnError)
	out := fs.String("out", "", "output trace path (.csv or .csv.gz); required")
	o := trace.DefaultSynth()
	fs.Int64Var(&o.Seed, "seed", o.Seed, "random seed")
	fs.IntVar(&o.Teams, "teams", o.Teams, "number of teams")
	fs.IntVar(&o.Jobs, "jobs", o.Jobs, "number of jobs")
	fs.Float64Var(&o.MeanInterarrival, "interarrival", o.MeanInterarrival, "mean seconds between submits")
	fs.BoolVar(&o.Burst, "burst", o.Burst, "even-numbered teams submit in bursts")
	fs.Float64Var(&o.DurMedian, "dur-median", o.DurMedian, "median job duration in seconds")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" {
		fs.Usage()
		return fmt.Errorf("--out is required")
	}
	t := trace.Synthetic(o)
	if err := t.Save(*out); err != nil {
		return err
	}
	st := t.Stats()
	fmt.Printf("wrote %s: %d jobs, %d teams, %.0f GPU-hours over %.1f days\n", *out, st.Jobs, st.Teams, st.GPUHours, st.SpanDays)
	return nil
}

func runCluster(args []string) error {
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	from := fs.String("from-trace", "", "trace to derive team quotas from; required")
	out := fs.String("out", "", "output cluster JSON; required")
	gpus := fs.Int("gpus", 0, "total GPUs (default: mean demand is 70% of capacity)")
	perNode := fs.Int("gpus-per-node", 8, "GPUs per node")
	gpuType := fs.String("gpu-type", "", "GPU type label for all nodes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *from == "" || *out == "" {
		fs.Usage()
		return fmt.Errorf("--from-trace and --out are required")
	}
	t, err := trace.Open(*from)
	if err != nil {
		return err
	}
	c := autoCluster(t, *gpus, *perNode)
	for i := range c.Nodes {
		c.Nodes[i].GPUType = *gpuType
	}
	if err := c.Save(*out); err != nil {
		return err
	}
	fmt.Printf("wrote %s: %d nodes, %d GPUs, %d teams\n", *out, len(c.Nodes), c.TotalGPUs(), len(c.Teams))
	return nil
}

func runConvert(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("convert needs a source: philly or pai")
	}
	switch args[0] {
	case "philly":
		return convertPhilly(args[1:])
	case "pai":
		return convertPAI(args[1:])
	}
	return fmt.Errorf("unknown trace source %q (philly or pai)", args[0])
}

func convertPhilly(args []string) error {
	fs := flag.NewFlagSet("convert philly", flag.ContinueOnError)
	jobLog := fs.String("job-log", "", "path to cluster_job_log (JSON); required")
	machines := fs.String("machine-list", "", "path to cluster_machine_list (CSV); writes a cluster file next to --out")
	out := fs.String("out", "", "output compact trace (.csv.gz); required")
	clusterOut := fs.String("cluster-out", "", "output cluster JSON (default: <out dir>/philly-cluster.json)")
	rack := fs.Int("rack-size", 16, "nodes per rack (the trace has no rack data)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *jobLog == "" || *out == "" {
		fs.Usage()
		return fmt.Errorf("--job-log and --out are required")
	}
	t, rep, err := trace.ConvertPhillyFile(*jobLog)
	if err != nil {
		return err
	}
	if err := t.Save(*out); err != nil {
		return err
	}
	fmt.Printf("philly: %d jobs in log; kept %d; dropped %d with no attempts, %d with no GPUs, %d with bad times, %d still running, %d with zero duration\n",
		rep.Total, rep.Kept, rep.NoAttempts, rep.NoGPUs, rep.BadTimes, rep.StillRunning, rep.ZeroDuration)
	fmt.Printf("trace start %s; wrote %s\n", rep.Start.Format("2006-01-02 15:04:05"), *out)
	if *machines != "" {
		f, err := os.Open(*machines)
		if err != nil {
			return err
		}
		defer f.Close()
		c, err := trace.PhillyCluster(f, *rack)
		if err != nil {
			return err
		}
		c.SetTeamsFromDemand(t.Demand())
		if *clusterOut == "" {
			*clusterOut = filepath.Join(filepath.Dir(*out), "philly-cluster.json")
		}
		if err := c.Save(*clusterOut); err != nil {
			return err
		}
		fmt.Printf("cluster: %d nodes, %d GPUs, %d teams; wrote %s\n", len(c.Nodes), c.TotalGPUs(), len(c.Teams), *clusterOut)
	}
	return nil
}

func convertPAI(args []string) error {
	fs := flag.NewFlagSet("convert pai", flag.ContinueOnError)
	dir := fs.String("dir", "", "directory with the extracted pai_*.csv tables; required")
	out := fs.String("out", "", "output compact trace (.csv.gz); required")
	clusterOut := fs.String("cluster-out", "", "output cluster JSON from pai_machine_spec.csv (default: <out dir>/pai-cluster.json)")
	top := fs.Int("top-teams", 12, "keep the N users with most GPU demand as teams, fold the rest into \"other\" (0 = keep all)")
	rack := fs.Int("rack-size", 16, "machines per rack (the trace has no rack data)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" || *out == "" {
		fs.Usage()
		return fmt.Errorf("--dir and --out are required")
	}
	t, rep, err := trace.ConvertPAI(*dir, trace.PAIOptions{TopTeams: *top})
	if err != nil {
		return err
	}
	if err := t.Save(*out); err != nil {
		return err
	}
	fmt.Printf("pai: %d jobs, %d task rows; kept %d GPU jobs in %d teams; dropped %d without GPUs, %d without tasks, %d unfinished, %d with bad times\n",
		rep.Jobs, rep.Tasks, rep.Kept, rep.Teams, rep.NoGPU, rep.NoTasks, rep.NotFinished, rep.BadTimes)
	fmt.Printf("wrote %s\n", *out)
	c, err := trace.PAICluster(*dir, *rack)
	if err != nil {
		fmt.Printf("no cluster file written: %v\n", err)
		return nil
	}
	c.SetTeamsFromDemand(t.Demand())
	if *clusterOut == "" {
		*clusterOut = filepath.Join(filepath.Dir(*out), "pai-cluster.json")
	}
	if err := c.Save(*clusterOut); err != nil {
		return err
	}
	fmt.Printf("cluster: %d GPU nodes, %d GPUs, %d teams; wrote %s\n", len(c.Nodes), c.TotalGPUs(), len(c.Teams), *clusterOut)
	return nil
}
