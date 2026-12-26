package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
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
	fromDay := fs.Float64("from-day", 0, "skip jobs submitted before this day of the trace")
	days := fs.Float64("days", 0, "only take jobs submitted in the N days after that (0 = all)")
	maxJobs := fs.Int("max-jobs", 0, "only simulate the first N jobs")
	load := fs.Float64("load", 0, "with a cluster file: drop nodes until mean demand is this share of capacity (0.7 = 70%), and derive quotas again")
	gpus := fs.Int("gpus", 0, "when no cluster file: total GPUs (default: sized so mean demand is 70% of capacity)")
	gpusPerNode := fs.Int("gpus-per-node", 8, "when no cluster file: GPUs per node")
	estSigma := fs.Float64("estimate-sigma", 0, "log-normal error on duration estimates (0 = exact)")
	idle := fs.Bool("idle", false, "detect allocated-but-idle GPUs from the idle stretches recorded in the trace")
	reclaim := fs.String("reclaim", "over-quota", "what to do with idle GPUs when jobs wait: none, over-quota, backlog")
	idleWindow := fs.Float64("idle-window", 1800, "seconds a GPU must look idle before it is flagged")
	spread := fs.Float64("spread-penalty", 0, "extra run time for a one-node job split over nodes (0.2 = 20% longer)")
	ckpt := fs.Duration("checkpoint", 0, "jobs write a checkpoint after this much work, and a stopped job resumes from it (0 = it starts again)")
	restart := fs.Duration("restart-cost", 0, "time a resumed job holds its GPUs before it makes progress")
	victims := fs.String("victims", "", "which jobs preemption stops first: youngest, cheapest (least work since a checkpoint); default: the preset's")
	maxLoss := fs.Duration("max-loss", 0, "never stop a job that would waste more than this per GPU (0 = no limit)")
	mtbf := fs.Duration("node-mtbf", 0, "mean time between failures of one node (0 = nodes never fail)")
	repair := fs.Duration("node-repair", 4*time.Hour, "how long a failed node stays down")
	copies := fs.Int("copies", 1, "with a cluster file: replay the jobs this many times over, a few minutes apart, on as many times the nodes")
	seed := fs.Int64("seed", 1, "random seed for estimate errors")
	aging := fs.Float64("aging", 0.02, "DRF aging per hour waited, in share units")
	parallel := fs.Int("parallel", 3, "schedulers to run at once")
	window := fs.Int("window", 0, "how many queued jobs to look at past a blocked one (0 = the preset)")
	reserveAfter := fs.Duration("reserve-after", 0, "how long a blocked job waits before later jobs may no longer delay it")
	placeWait := fs.Duration("placement-wait", 0, "longest a one-node job is held back when only a split placement is free")
	placeShare := fs.Float64("placement-wait-share", 0.2, "and never longer than this share of its estimated duration")
	noReserve := fs.Bool("no-reservation", false, "let any job that fits pass a blocked one, instead of keeping a place for it")
	cpuProfile := fs.String("cpuprofile", "", "write a CPU profile here")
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
	if *fromDay > 0 || *days > 0 {
		to := 0.0
		if *days > 0 {
			to = (*fromDay + *days) * 86400
		}
		t = t.Window(*fromDay*86400, to, true)
	}
	if *maxJobs > 0 && *maxJobs < len(t.Jobs) {
		t.Jobs = t.Jobs[:*maxJobs]
	}
	if len(t.Jobs) == 0 {
		return fmt.Errorf("no jobs in that part of %s", *tracePath)
	}
	var c *model.Cluster
	if *clusterPath != "" {
		c, err = model.LoadCluster(*clusterPath)
		if err != nil {
			return err
		}
		if *copies > 1 {
			t, c = t.Repeat(*copies, 211), c.Repeat(*copies)
			c.SetTeamsFromDemand(t.Demand(), t.Largest())
		}
		if *load > 0 {
			c = c.Shrink(int(meanDemand(t) / *load))
			c.SetTeamsFromDemand(t.Demand(), t.Largest())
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
	opts.Idle.Window = *idleWindow
	opts.SpreadPenalty = *spread
	opts.CheckpointEvery = ckpt.Seconds()
	opts.RestartCost = restart.Seconds()
	opts.NodeMTBF = mtbf.Seconds()
	opts.NodeRepair = repair.Seconds()
	if *victims != "" && *victims != "youngest" && *victims != "cheapest" {
		return fmt.Errorf("--victims must be youngest or cheapest, not %q", *victims)
	}
	if *idle && !t.HasIdle() {
		return fmt.Errorf("%s has no recorded idle stretches, so --idle has nothing to read", *tracePath)
	}

	var names []string
	if *schedName == "all" {
		names = sched.PresetNames()
	} else {
		names = strings.Split(*schedName, ",")
	}
	policies := make([]*sched.Policy, len(names))
	for i, name := range names {
		po, err := sched.Preset(strings.TrimSpace(name))
		if err != nil {
			return err
		}
		// Flags change a preset only when given.
		fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "aging":
				po.AgingPerHour = *aging
			case "victims":
				po.CheapVictims = *victims == "cheapest"
			case "max-loss":
				po.MaxLoss = maxLoss.Seconds()
			case "reserve-after":
				po.ReserveAfter = reserveAfter.Seconds()
			case "placement-wait":
				if po.Topology {
					po.PlacementWait, po.PlacementWaitShare = placeWait.Seconds(), *placeShare
				}
			}
		})
		if *window > 0 {
			po.Window = *window
		}
		if *noReserve && po.Order == "drf" {
			po.Backfill, po.SkipBlocked = false, true
			po.Name += "-no-reservation"
		}
		policies[i] = sched.New(po)
	}
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			return err
		}
		defer pprof.StopCPUProfile()
	}
	// Runs share nothing but the read-only cluster, so they go in parallel.
	results := make([]*sim.Metrics, len(names))
	errs := make([]error, len(names))
	took := make([]time.Duration, len(names))
	slots := make(chan struct{}, max(1, *parallel))
	var wg sync.WaitGroup
	for i := range policies {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			started := time.Now()
			results[i], errs[i] = sim.Run(c, cloneTrace(t), policies[i], opts)
			took[i] = time.Since(started)
		}()
	}
	wg.Wait()
	for i, name := range names {
		if errs[i] != nil {
			return fmt.Errorf("%s: %w", name, errs[i])
		}
		if !*quiet {
			fmt.Printf("ran %-26s in %s\n", name, took[i].Round(time.Millisecond))
		}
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

// meanDemand is the trace's GPU time spread evenly over the time jobs arrive.
func meanDemand(t *trace.Trace) float64 {
	last := t.Jobs[len(t.Jobs)-1].Submit - t.Jobs[0].Submit
	return t.Stats().GPUHours * 3600 / max(last, 1)
}

// autoCluster sizes a uniform cluster so the trace's mean demand is 70% of
// capacity, and sets quotas from demand.
func autoCluster(t *trace.Trace, gpus, perNode int) *model.Cluster {
	if gpus <= 0 {
		gpus = int(meanDemand(t)/0.7 + 0.5)
		if gpus < perNode {
			gpus = perNode
		}
		gpus = (gpus + perNode - 1) / perNode * perNode
	}
	c := model.UniformCluster("auto", gpus/perNode, perNode, "", 16, model.Defaults{})
	c.Source = "sized from trace demand"
	c.SetTeamsFromDemand(t.Demand(), t.Largest())
	return c
}

func printSummary(w io.Writer, rs []*sim.Metrics) {
	fmt.Fprintf(w, "%-26s %9s %9s %10s %10s %8s %6s %6s %7s %7s %7s %8s %7s\n",
		"scheduler", "wait p50", "wait p95", "large p95", "delay p95", "fair sd", "jain", "starve", "alloc", "useful", "split", "preempt", "lost h")
	for _, m := range rs {
		fmt.Fprintf(w, "%-26s %8.1fm %8.1fm %9.1fm %9.1fm %8.3f %6.3f %6d %6.1f%% %6.1f%% %7d %8d %7.0f\n",
			m.Scheduler, m.WaitP50Min, m.WaitP95Min, m.LargeWaitP95Min, m.DelayP95Min, m.FairnessDeviation, m.FairnessJain, m.Starved,
			m.UtilAllocated*100, m.UtilUseful*100, m.SplitJobs, m.Preemptions, m.LostGPUHours)
	}
	if len(rs) > 0 {
		m := rs[0]
		fmt.Fprintf(w, "\n%d jobs on %d GPUs over %.1f days.\n", m.Jobs, m.GPUs, m.TraceSpanH/24)
		fmt.Fprintln(w, "wait: submit to first start; large: jobs bigger than one node. delay: all time lost, including reruns after preemption.")
		fmt.Fprintln(w, "fair sd: spread of weighted dominant shares among teams with a backlog, 0 is even.")
		fmt.Fprintln(w, "alloc/useful: GPU time held, and held by runs that were not thrown away. split: one-node jobs placed on several.")
		for _, r := range rs {
			if r.NeverStarted > 0 || r.Dropped > 0 {
				fmt.Fprintf(w, "%-26s %d jobs never started, %d dropped as larger than the cluster\n", r.Scheduler, r.NeverStarted, r.Dropped)
			}
		}
		if m.Settings.Idle.Enabled {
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
	util := fs.String("gpu-util", "", "path to cluster_gpu_util (CSV); adds each job's recorded idle stretches")
	utilBelow := fs.Float64("idle-below", 5, "utilisation percent below which a GPU-minute is idle")
	idleMin := fs.Int("idle-min", 15, "shortest idle stretch to record, in minutes")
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
	if *util != "" {
		f, err := os.Open(*util)
		if err != nil {
			return err
		}
		defer f.Close()
		u, err := trace.AddPhillyIdle(t, rep.Holds(), f, *utilBelow, *idleMin)
		if err != nil {
			return err
		}
		fmt.Printf("utilisation: %d rows cover %.0f%% of job time; %d jobs have %d idle stretches, %.0f of %.0f covered GPU-hours\n",
			u.Rows, 100*float64(u.CoveredMinutes)/float64(u.JobMinutes), u.JobsWithIdle, u.Spans, u.IdleGPUHours, u.CoveredGPUHrs)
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
		c.SetTeamsFromDemand(t.Demand(), t.Largest())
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
	fromDay := fs.Float64("from-day", 0, "keep jobs submitted from this day of the trace")
	days := fs.Float64("days", 0, "keep this many days after that (0 = all)")
	rack := fs.Int("rack-size", 16, "machines per rack (the trace has no rack data)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" || *out == "" {
		fs.Usage()
		return fmt.Errorf("--dir and --out are required")
	}
	t, rep, err := trace.ConvertPAI(*dir, trace.PAIOptions{TopTeams: *top, FromDay: *fromDay, Days: *days})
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
	c.SetTeamsFromDemand(t.Demand(), t.Largest())
	if *clusterOut == "" {
		*clusterOut = filepath.Join(filepath.Dir(*out), "pai-cluster.json")
	}
	if err := c.Save(*clusterOut); err != nil {
		return err
	}
	fmt.Printf("cluster: %d GPU nodes, %d GPUs, %d teams; wrote %s\n", len(c.Nodes), c.TotalGPUs(), len(c.Teams), *clusterOut)
	return nil
}
