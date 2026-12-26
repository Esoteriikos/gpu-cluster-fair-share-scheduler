package main

import (
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

// replayFlags choose a trace, a cluster and policies. simulate and ui share
// them.
type replayFlags struct {
	fs           *flag.FlagSet
	tracePath    *string
	clusterPath  *string
	schedName    *string
	fromDay      *float64
	days         *float64
	maxJobs      *int
	load         *float64
	gpus         *int
	gpusPerNode  *int
	estSigma     *float64
	idle         *bool
	reclaim      *string
	idleWindow   *float64
	spread       *float64
	ckpt         *time.Duration
	restart      *time.Duration
	victims      *string
	maxLoss      *time.Duration
	mtbf         *time.Duration
	repair       *time.Duration
	copies       *int
	seed         *int64
	aging        *float64
	window       *int
	reserveAfter *time.Duration
	placeWait    *time.Duration
	placeShare   *float64
	noReserve    *bool
}

func addReplayFlags(fs *flag.FlagSet) *replayFlags {
	f := &replayFlags{fs: fs}
	f.tracePath = fs.String("trace", "", "compact trace CSV (.gz ok); required")
	f.clusterPath = fs.String("cluster", "", "cluster JSON; default: a cluster sized to the trace with quotas from demand")
	f.schedName = fs.String("scheduler", "all", "scheduler preset or \"all\": "+strings.Join(sched.PresetNames(), ", "))
	f.fromDay = fs.Float64("from-day", 0, "skip jobs submitted before this day of the trace")
	f.days = fs.Float64("days", 0, "only take jobs submitted in the N days after that (0 = all)")
	f.maxJobs = fs.Int("max-jobs", 0, "only simulate the first N jobs")
	f.load = fs.Float64("load", 0, "with a cluster file: drop nodes until mean demand is this share of capacity (0.7 = 70%), and derive quotas again")
	f.gpus = fs.Int("gpus", 0, "when no cluster file: total GPUs (default: sized so mean demand is 70% of capacity)")
	f.gpusPerNode = fs.Int("gpus-per-node", 8, "when no cluster file: GPUs per node")
	f.estSigma = fs.Float64("estimate-sigma", 0, "log-normal error on duration estimates (0 = exact)")
	f.idle = fs.Bool("idle", false, "detect allocated-but-idle GPUs from the idle stretches recorded in the trace")
	f.reclaim = fs.String("reclaim", "over-quota", "what to do with idle GPUs when jobs wait: none, over-quota, backlog")
	f.idleWindow = fs.Float64("idle-window", 1800, "seconds a GPU must look idle before it is flagged")
	f.spread = fs.Float64("spread-penalty", 0, "extra run time for a one-node job split over nodes (0.2 = 20% longer)")
	f.ckpt = fs.Duration("checkpoint", 0, "jobs write a checkpoint after this much work, and a stopped job resumes from it (0 = it starts again)")
	f.restart = fs.Duration("restart-cost", 0, "time a resumed job holds its GPUs before it makes progress")
	f.victims = fs.String("victims", "", "which jobs preemption stops first: youngest, cheapest (least work since a checkpoint); default: the preset's")
	f.maxLoss = fs.Duration("max-loss", 0, "never stop a job that would waste more than this per GPU (0 = no limit)")
	f.mtbf = fs.Duration("node-mtbf", 0, "mean time between failures of one node (0 = nodes never fail)")
	f.repair = fs.Duration("node-repair", 4*time.Hour, "how long a failed node stays down")
	f.copies = fs.Int("copies", 1, "with a cluster file: replay the jobs this many times over, a few minutes apart, on as many times the nodes")
	f.seed = fs.Int64("seed", 1, "random seed for estimate errors")
	f.aging = fs.Float64("aging", 0.02, "DRF aging per hour waited, in share units")
	f.window = fs.Int("window", 0, "how many queued jobs to look at past a blocked one (0 = the preset)")
	f.reserveAfter = fs.Duration("reserve-after", 0, "how long a blocked job waits before later jobs may no longer delay it")
	f.placeWait = fs.Duration("placement-wait", 0, "longest a one-node job is held back when only a split placement is free")
	f.placeShare = fs.Float64("placement-wait-share", 0.2, "and never longer than this share of its estimated duration")
	f.noReserve = fs.Bool("no-reservation", false, "let any job that fits pass a blocked one, instead of keeping a place for it")
	return f
}

// scenario is what the flags describe.
type scenario struct {
	trace    *trace.Trace
	cluster  *model.Cluster
	opts     sim.Options
	names    []string
	policies []*sched.Policy
}

func (f *replayFlags) read() (*scenario, error) {
	if *f.tracePath == "" {
		f.fs.Usage()
		return nil, fmt.Errorf("--trace is required")
	}
	t, err := trace.Open(*f.tracePath)
	if err != nil {
		return nil, err
	}
	if *f.fromDay > 0 || *f.days > 0 {
		to := 0.0
		if *f.days > 0 {
			to = (*f.fromDay + *f.days) * 86400
		}
		t = t.Window(*f.fromDay*86400, to, true)
	}
	if *f.maxJobs > 0 && *f.maxJobs < len(t.Jobs) {
		t.Jobs = t.Jobs[:*f.maxJobs]
	}
	if len(t.Jobs) == 0 {
		return nil, fmt.Errorf("no jobs in that part of %s", *f.tracePath)
	}
	var c *model.Cluster
	if *f.clusterPath != "" {
		c, err = model.LoadCluster(*f.clusterPath)
		if err != nil {
			return nil, err
		}
		if *f.copies > 1 {
			t, c = t.Repeat(*f.copies, 211), c.Repeat(*f.copies)
			c.SetTeamsFromDemand(t.Demand(), t.Largest())
		}
		if *f.load > 0 {
			c = c.Shrink(int(meanDemand(t) / *f.load))
			c.SetTeamsFromDemand(t.Demand(), t.Largest())
		}
	} else {
		c = autoCluster(t, *f.gpus, *f.gpusPerNode)
	}
	opts := sim.DefaultOptions()
	opts.EstimateSigma = *f.estSigma
	opts.Seed = *f.seed
	opts.Idle.Enabled = *f.idle
	opts.Idle.Reclaim = *f.reclaim
	opts.Idle.Window = *f.idleWindow
	opts.SpreadPenalty = *f.spread
	opts.CheckpointEvery = f.ckpt.Seconds()
	opts.RestartCost = f.restart.Seconds()
	opts.NodeMTBF = f.mtbf.Seconds()
	opts.NodeRepair = f.repair.Seconds()
	if *f.victims != "" && *f.victims != "youngest" && *f.victims != "cheapest" {
		return nil, fmt.Errorf("--victims must be youngest or cheapest, not %q", *f.victims)
	}
	if *f.idle && !t.HasIdle() {
		return nil, fmt.Errorf("%s has no recorded idle stretches, so --idle has nothing to read", *f.tracePath)
	}

	var names []string
	if *f.schedName == "all" {
		names = sched.PresetNames()
	} else {
		names = strings.Split(*f.schedName, ",")
	}
	policies := make([]*sched.Policy, len(names))
	for i, name := range names {
		po, err := sched.Preset(strings.TrimSpace(name))
		if err != nil {
			return nil, err
		}
		// Flags change a preset only when given.
		f.fs.Visit(func(given *flag.Flag) {
			switch given.Name {
			case "aging":
				po.AgingPerHour = *f.aging
			case "victims":
				po.CheapVictims = *f.victims == "cheapest"
			case "max-loss":
				po.MaxLoss = f.maxLoss.Seconds()
			case "reserve-after":
				po.ReserveAfter = f.reserveAfter.Seconds()
			case "placement-wait":
				if po.Topology {
					po.PlacementWait, po.PlacementWaitShare = f.placeWait.Seconds(), *f.placeShare
				}
			}
		})
		if *f.window > 0 {
			po.Window = *f.window
		}
		if *f.noReserve && po.Order == "drf" {
			po.Backfill, po.SkipBlocked = false, true
			po.Name += "-no-reservation"
		}
		policies[i] = sched.New(po)
	}
	return &scenario{trace: t, cluster: c, opts: opts, names: names, policies: policies}, nil
}
