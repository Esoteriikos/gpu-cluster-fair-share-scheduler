package sched_test

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

const minute = 60.0

// recorder wraps a policy and notes when and where each job first started.
type recorder struct {
	sim.Scheduler
	start map[string]float64
	slots map[string][]sim.Slot
}

func (r *recorder) Round(st *sim.State) {
	r.Scheduler.Round(st)
	for id, run := range st.Running {
		if _, ok := r.start[id]; !ok {
			r.start[id] = run.Start
			r.slots[id] = run.Slots
		}
	}
}

func cluster(nodes, perNode int, teams ...model.Team) *model.Cluster {
	c := model.UniformCluster("toy", nodes, perNode, "", 2, model.Defaults{})
	c.Teams = teams
	return c
}

// job times are in minutes to keep the hand-worked schedules readable.
func job(id, team string, submit float64, gpus int, dur float64) *model.Job {
	return &model.Job{ID: id, Team: team, Submit: submit * minute, GPUs: gpus, Duration: dur * minute}
}

func run(t *testing.T, c *model.Cluster, name string, edit func(*sched.Options, *sim.Options), jobs ...*model.Job) (*sim.Metrics, *recorder) {
	t.Helper()
	po, err := sched.Preset(name)
	if err != nil {
		t.Fatal(err)
	}
	so := sim.DefaultOptions()
	if edit != nil {
		edit(&po, &so)
	}
	tr := &trace.Trace{Jobs: jobs}
	tr.Sort()
	rec := &recorder{Scheduler: sched.New(po), start: map[string]float64{}, slots: map[string][]sim.Slot{}}
	m, err := sim.Run(c, tr, rec, so)
	if err != nil {
		t.Fatal(err)
	}
	if m.Completed+m.NeverStarted+m.Dropped != len(jobs) {
		t.Fatalf("%d completed + %d never started + %d dropped != %d jobs", m.Completed, m.NeverStarted, m.Dropped, len(jobs))
	}
	return m, rec
}

func (r *recorder) want(t *testing.T, starts map[string]float64) {
	t.Helper()
	for id, w := range starts {
		got, ok := r.start[id]
		if !ok || math.Abs(got-w*minute) > 1e-6 {
			t.Errorf("job %s started at minute %v (started=%v), want %v", id, got/minute, ok, w)
		}
	}
}

// Four GPUs, two each. Team a's second job must wait for its quota although
// b's GPUs are free the whole time; DRF lets a borrow them at once.
func TestHardQuotaLeavesFreeGPUsUnused(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	jobs := func() []*model.Job {
		return []*model.Job{job("a1", "a", 0, 2, 10), job("a2", "a", 0, 2, 10)}
	}
	m, r := run(t, c, "fifo", nil, jobs()...)
	r.want(t, map[string]float64{"a1": 0, "a2": 10})
	if m.WaitP95Min != 9.5 { // waits 0 and 10: p95 interpolates to 9.5
		t.Errorf("wait p95 = %v, want 9.5", m.WaitP95Min)
	}
	_, r = run(t, c, "drf", nil, jobs()...)
	r.want(t, map[string]float64{"a1": 0, "a2": 0})
}

// A team stuck at its quota must not hold up another team that is not.
func TestQuotaBlockedTeamDoesNotBlockOthers(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	var jobs []*model.Job
	for i := 0; i < 100; i++ {
		jobs = append(jobs, job("a"+string(rune('0'+i/10))+string(rune('0'+i%10)), "a", 0, 2, 1))
	}
	jobs = append(jobs, job("b1", "b", 1, 2, 5))
	_, r := run(t, c, "fifo", nil, jobs...)
	r.want(t, map[string]float64{"b1": 1})
}

// Team a fills the cluster and queues more; b arrives later. When GPUs free
// up, DRF serves b (share 0) before a's older jobs. FIFO order would not.
func TestDRFServesTheTeamWithTheSmallerShare(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	jobs := []*model.Job{
		job("a1", "a", 0, 2, 10), job("a2", "a", 0, 2, 20), job("a3", "a", 1, 2, 10), job("b1", "b", 2, 2, 10),
	}
	_, r := run(t, c, "drf", nil, jobs...)
	r.want(t, map[string]float64{"b1": 10, "a3": 20})
}

// With enough aging, the hour a3 has waited outranks b's smaller share.
func TestAgingLetsALongWaitWin(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	jobs := []*model.Job{
		job("a1", "a", 0, 2, 60), job("a2", "a", 0, 2, 120), job("a3", "a", 1, 2, 10), job("b1", "b", 58, 2, 10),
	}
	_, r := run(t, c, "drf", func(p *sched.Options, _ *sim.Options) { p.AgingPerHour = 2 }, jobs...)
	r.want(t, map[string]float64{"a3": 60, "b1": 70})
}

// big needs all four GPUs and can start at minute 10. "short" ends by then
// and may pass it; "long" would push it back and may not.
func TestBackfillNeverDelaysTheReservedJob(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 4, Weight: 1})
	jobs := func() []*model.Job {
		return []*model.Job{
			job("first", "a", 0, 2, 10), job("big", "a", 1, 4, 10), job("long", "a", 2, 1, 30), job("short", "a", 3, 1, 5),
		}
	}
	_, r := run(t, c, "drf-topo-backfill", nil, jobs()...)
	r.want(t, map[string]float64{"first": 0, "short": 3, "big": 10, "long": 20})
	_, r = run(t, c, "drf-topo", nil, jobs()...)
	r.want(t, map[string]float64{"big": 10, "long": 20, "short": 20})
}

// Team a borrows the whole cluster. b asks for its quota at minute 30 and
// gets it by preempting a's youngest job, which restarts and pays for it.
func TestPreemptionReturnsAQuota(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	jobs := []*model.Job{
		job("a1", "a", 0, 2, 60), job("a2", "a", 1, 2, 60), job("b1", "b", 30, 2, 10),
	}
	m, r := run(t, c, "drf-topo-backfill-preempt", nil, jobs...)
	r.want(t, map[string]float64{"a1": 0, "a2": 1, "b1": 30})
	if m.Preemptions != 1 {
		t.Fatalf("preemptions = %d, want 1", m.Preemptions)
	}
	if want := 29.0 * 2 / 60; math.Abs(m.LostGPUHours-want) > 1e-9 {
		t.Errorf("lost %v GPU-hours, want %v", m.LostGPUHours, want)
	}
	// a2 reruns from minute 40 to 100: 100 - 1 submitted - 60 long = 39 lost.
	if m.Teams[0].DelayP95Min < 37 || m.Teams[0].DelayP95Min > 39 {
		t.Errorf("team a delay p95 = %v, want just under 39", m.Teams[0].DelayP95Min)
	}
	if m.MakespanH != 100.0/60 {
		t.Errorf("makespan %v h, want %v", m.MakespanH, 100.0/60)
	}
}

func TestPreemptionLimits(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	// b asks at minute 5; a's jobs are protected for their first 10 minutes.
	_, r := run(t, c, "drf-topo-backfill-preempt", nil,
		job("a1", "a", 0, 2, 60), job("a2", "a", 0, 2, 60), job("b1", "b", 5, 2, 10))
	r.want(t, map[string]float64{"b1": 10})
	// b asks for more than its quota: borrowing is no ground to preempt.
	m, r := run(t, c, "drf-topo-backfill-preempt", nil,
		job("a1", "a", 0, 2, 60), job("a2", "a", 0, 2, 60), job("b1", "b", 30, 3, 10))
	r.want(t, map[string]float64{"b1": 60})
	if m.Preemptions != 0 {
		t.Errorf("preemptions = %d, want 0", m.Preemptions)
	}
}

// Node 0 keeps 6 free GPUs and node 1 keeps 2. First fit breaks into node 0;
// best fit fills node 1, so the 6-GPU job still finds a whole node.
func TestTopologyPacksSoLargeJobsFit(t *testing.T) {
	c := cluster(2, 8, model.Team{Name: "a", Quota: 16, Weight: 1})
	jobs := func() []*model.Job {
		return []*model.Job{
			job("w", "a", 0, 8, 1), job("x", "a", 0, 6, 100), job("y", "a", 2, 2, 100), job("z", "a", 3, 6, 100), job("v", "a", 4, 2, 100),
		}
	}
	// w takes node 0 and x node 1. At minute 1 w leaves, so node 0 has 8 free
	// and node 1 has 2. First fit puts y on node 0, z beside it, v on node 1.
	_, r := run(t, c, "drf", nil, jobs()...)
	if got := nodesOf(r.slots["y"]); !reflect.DeepEqual(got, []int{0}) {
		t.Errorf("first fit put y on nodes %v, want [0]", got)
	}
	_, r = run(t, c, "drf-topo", nil, jobs()...)
	if got := nodesOf(r.slots["y"]); !reflect.DeepEqual(got, []int{1}) {
		t.Errorf("best fit put y on nodes %v, want [1]", got)
	}
}

func nodesOf(slots []sim.Slot) []int {
	var out []int
	seen := map[int]bool{}
	for _, s := range slots {
		if !seen[s.Node] {
			seen[s.Node] = true
			out = append(out, s.Node)
		}
	}
	return out
}

// GPUs 0-1 are taken, leaving 2 free in the first NVLink domain and 4 in the
// second. A 4-GPU job belongs in the second; first fit straddles both.
func TestTopologyKeepsAJobInOneNVLinkDomain(t *testing.T) {
	c := cluster(1, 8, model.Team{Name: "a", Quota: 8, Weight: 1})
	jobs := func() []*model.Job { return []*model.Job{job("p", "a", 0, 2, 10), job("q", "a", 1, 4, 10)} }
	m, _ := run(t, c, "drf", nil, jobs()...)
	if m.CrossDomainJobs != 1 {
		t.Errorf("first fit straddled %d jobs, want 1", m.CrossDomainJobs)
	}
	m, r := run(t, c, "drf-topo", nil, jobs()...)
	if m.CrossDomainJobs != 0 || r.slots["q"][0].GPU != 4 {
		t.Errorf("topology placement used %v, %d straddled", r.slots["q"], m.CrossDomainJobs)
	}
}

func TestLargeJobStaysInOneRack(t *testing.T) {
	// Racks hold two 4-GPU nodes. One GPU on node 0 is busy, so an 8-GPU job
	// fits whole only in the second rack.
	c := cluster(4, 4, model.Team{Name: "a", Quota: 16, Weight: 1})
	jobs := func() []*model.Job { return []*model.Job{job("p", "a", 0, 1, 10), job("q", "a", 1, 8, 10)} }
	m, _ := run(t, c, "drf", nil, jobs()...)
	if m.CrossRackJobs != 1 {
		t.Errorf("first fit crossed racks %d times, want 1", m.CrossRackJobs)
	}
	m, r := run(t, c, "drf-topo", nil, jobs()...)
	if got := nodesOf(r.slots["q"]); m.CrossRackJobs != 0 || !reflect.DeepEqual(got, []int{2, 3}) {
		t.Errorf("topology used nodes %v, want [2 3]", got)
	}
}

func TestStarvationCountsOnlyTeamsBelowQuota(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	// a holds everything for ten hours. b1 waits 599 minutes below quota: one
	// event. a3 waits as long, but a is over its quota: none.
	m, _ := run(t, c, "drf", nil,
		job("a1", "a", 0, 2, 600), job("a2", "a", 0, 2, 600), job("a3", "a", 1, 2, 10), job("b1", "b", 1, 2, 10))
	if m.Starved != 1 || m.Teams[1].Starved != 1 {
		t.Errorf("starvation events = %d (b: %d), want 1, all b", m.Starved, m.Teams[1].Starved)
	}
}

// a1 is over quota and idle from minute 60 to 180. Samples every 5 minutes
// and a 30-minute window flag it at minute 85 or 90; b1 has waited since 61.
func TestIdleReclaim(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
	jobs := func() []*model.Job {
		a := job("a1", "a", 0, 4, 240)
		a.Idle = []model.Span{{Start: 60 * minute, Len: 120 * minute}}
		return []*model.Job{a, job("b1", "b", 61, 4, 10)}
	}
	on := func(policy string) func(*sched.Options, *sim.Options) {
		return func(_ *sched.Options, o *sim.Options) { o.Idle.Enabled, o.Idle.Reclaim = true, policy }
	}
	m, r := run(t, c, "drf", on("none"), jobs()...)
	r.want(t, map[string]float64{"b1": 240})
	if m.IdleDetections != 1 || m.Reclaims != 0 || math.Abs(m.IdleGPUHours-8) > 0.4 {
		t.Errorf("detect only: %d detections, %d reclaims, %v idle GPU-hours, want 1, 0, about 8", m.IdleDetections, m.Reclaims, m.IdleGPUHours)
	}
	m, r = run(t, c, "drf", on("over-quota"), jobs()...)
	at := r.start["b1"] / minute
	if at < 85 || at > 91 {
		t.Errorf("b1 started at minute %v, want 85 to 91", at)
	}
	if want := (180 - at) * 4 / 60; m.Reclaims != 1 || m.FalseReclaims != 0 || math.Abs(m.RecoveredGPUHours-want) > 0.1 {
		t.Errorf("%d reclaims (%d false), %v GPU-hours recovered, want 1 (0), %v", m.Reclaims, m.FalseReclaims, m.RecoveredGPUHours, want)
	}
	// b1 ran inside a1's idle stretch, so a1 is back at minute 180 with 60
	// minutes of work left and ends when it would have anyway.
	if math.Abs(m.MakespanH-4) > 0.01 || m.Teams[0].DelayP95Min > 0.01 {
		t.Errorf("makespan %v h, team a delay %v min, want 4 and 0", m.MakespanH, m.Teams[0].DelayP95Min)
	}
}

func TestSpreadPenaltySlowsOnlySplitJobs(t *testing.T) {
	c := cluster(2, 4, model.Team{Name: "a", Quota: 8, Weight: 1})
	// Two GPUs are busy on each node, so the 4-GPU job is split; the 3-GPU
	// jobs that caused it are not.
	m, _ := run(t, c, "drf-topo", func(_ *sched.Options, o *sim.Options) { o.SpreadPenalty = 0.5 },
		job("p", "a", 0, 2, 100), job("q", "a", 0, 3, 100), job("r", "a", 1, 3, 100))
	if m.SplitJobs != 1 || math.Abs(m.MakespanH*60-151) > 1e-6 {
		t.Errorf("split %d, makespan %v min, want 1 and 151", m.SplitJobs, m.MakespanH*60)
	}
}

// Every policy must finish every job, repeat exactly, and never lose or
// double-book a GPU (State panics on that) on a busy generated workload.
func TestAllPoliciesFinishAndRepeat(t *testing.T) {
	o := trace.DefaultSynth()
	o.Jobs = 600
	tr := trace.Synthetic(o)
	c := model.UniformCluster("busy", 12, 8, "", 4, model.Defaults{})
	c.SetTeamsFromDemand(tr.Demand(), tr.Largest())
	for _, name := range sched.PresetNames() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var last *sim.Metrics
			for i := 0; i < 2; i++ {
				jobs := make([]*model.Job, len(tr.Jobs))
				for k, j := range tr.Jobs {
					cp := *j
					if k%5 == 0 && cp.Duration > 7200 {
						cp.Idle = []model.Span{{Start: 600, Len: 5400}}
					}
					jobs[k] = &cp
				}
				m, _ := run(t, c, name, func(_ *sched.Options, o *sim.Options) { o.Idle.Enabled = true; o.EstimateSigma = 0.5 }, jobs...)
				if m.NeverStarted != 0 || m.Dropped != 0 {
					t.Fatalf("%d never started, %d dropped", m.NeverStarted, m.Dropped)
				}
				if last != nil && !reflect.DeepEqual(m, last) {
					t.Fatal("two runs with the same inputs differ")
				}
				last = m
			}
		})
	}
}

func TestUnknownPresetNamesTheKnownOnes(t *testing.T) {
	if _, err := sched.Preset("nope"); err == nil || !strings.Contains(err.Error(), "drf-topo") {
		t.Fatalf("err = %v", err)
	}
}

// Team a's 3-GPU job is over its quota. The default Kubernetes scheduler
// would still start the 1-GPU job behind it, so the baseline must too.
func TestFIFOPassesOverBlockedJobs(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 3, Weight: .75}, model.Team{Name: "b", Quota: 1, Weight: .25})
	_, r := run(t, c, "fifo", nil, job("a1", "a", 0, 2, 10), job("a2", "a", 1, 3, 10), job("a3", "a", 2, 1, 5))
	r.want(t, map[string]float64{"a3": 2, "a2": 10})
}

// Jobs that need different GPU types never compete, so a full V100 pool must
// not hold back a T4 job when backfill is on.
func TestBackfillAcrossGPUTypes(t *testing.T) {
	c := cluster(2, 2, model.Team{Name: "a", Quota: 4, Weight: 1})
	c.Nodes[0].GPUType, c.Nodes[1].GPUType = "V100", "T4"
	typed := func(j *model.Job, gpu string) *model.Job { j.GPUType = gpu; return j }
	jobs := []*model.Job{
		typed(job("v1", "a", 0, 2, 10), "V100"), typed(job("v2", "a", 1, 2, 10), "V100"), typed(job("t1", "a", 2, 2, 60), "T4"),
	}
	_, r := run(t, c, "drf-topo-backfill", nil, jobs...)
	r.want(t, map[string]float64{"v2": 10, "t1": 2})
}

// "late" was expected to end at minute 5 but runs to 60. big must not lose
// its place to "small" just because late looks as if it is about to finish.
func TestOverdueJobIsNotASurplus(t *testing.T) {
	c := cluster(1, 8, model.Team{Name: "a", Quota: 8, Weight: 1})
	po, _ := sched.Preset("drf-topo-backfill")
	jobs := []*model.Job{
		job("late", "a", 0, 4, 60), job("base", "a", 0, 2, 15), job("big", "a", 1, 4, 10), job("small", "a", 10, 2, 100),
	}
	early := &estimates{Scheduler: sched.New(po), of: map[string]float64{"late": 5 * minute}}
	rec := &recorder{Scheduler: early, start: map[string]float64{}, slots: map[string][]sim.Slot{}}
	if _, err := sim.Run(c, &trace.Trace{Jobs: jobs}, rec, sim.DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	// base leaves at 15, which gives big its 4 GPUs if small has not taken 2.
	rec.want(t, map[string]float64{"big": 15, "small": 25})
}

// estimates overrides some jobs' duration estimates.
type estimates struct {
	sim.Scheduler
	of map[string]float64
}

func (e *estimates) Round(st *sim.State) {
	for id, r := range st.Running {
		if v, ok := e.of[id]; ok {
			r.Job.Estimate = v
		}
	}
	e.Scheduler.Round(st)
}

// The same jobs as TestBackfillNeverDelaysTheReservedJob without the
// reservation: "long" takes a GPU that big needs and pushes it to minute 32.
func TestWithoutAReservationALargeJobIsPassed(t *testing.T) {
	c := cluster(1, 4, model.Team{Name: "a", Quota: 4, Weight: 1})
	m, r := run(t, c, "drf-topo", func(o *sched.Options, _ *sim.Options) { o.SkipBlocked = true },
		job("first", "a", 0, 2, 10), job("big", "a", 1, 4, 10), job("long", "a", 2, 1, 30), job("short", "a", 3, 1, 5))
	r.want(t, map[string]float64{"first": 0, "long": 2, "short": 3, "big": 32})
	if m.LargeJobs != 0 {
		t.Errorf("large jobs = %d; none is bigger than the node", m.LargeJobs)
	}
}

// Team a holds all four GPUs, two over its quota, when b asks for two at
// minute 40. Checkpoints come every 10 minutes and resuming takes 2.
// Stopping a1 (started at 0) loses nothing but the restart; a2 (started at 1)
// is 9 minutes past its last checkpoint.
func TestPreemptionResumesFromACheckpoint(t *testing.T) {
	jobs := func() []*model.Job {
		return []*model.Job{job("a1", "a", 0, 2, 100), job("a2", "a", 1, 2, 100), job("b1", "b", 40, 2, 10)}
	}
	for _, tc := range []struct {
		name     string
		edit     func(*sched.Options)
		b1       float64 // start of b1
		lost     float64 // GPU-minutes
		makespan float64
	}{
		// a2 restarts at 50 from minute 30 of its work: 50 + 2 + 70.
		{"youngest", func(*sched.Options) {}, 40, (9 + 2) * 2, 122},
		// a1 restarts at 50 from minute 40 of its work: 50 + 2 + 60.
		{"cheapest", func(o *sched.Options) { o.CheapVictims = true }, 40, 2 * 2, 112},
		// Stopping a1 wastes 2 minutes a GPU and a2 11, so a cap of 1 minute
		// protects both and b1 waits for a1 to end.
		{"cap allows", func(o *sched.Options) { o.CheapVictims, o.MaxLoss = true, 2*minute }, 40, 2 * 2, 112},
		{"cap forbids", func(o *sched.Options) { o.CheapVictims, o.MaxLoss = true, 1*minute }, 100, 0, 110},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cluster(1, 4, model.Team{Name: "a", Quota: 2, Weight: .5}, model.Team{Name: "b", Quota: 2, Weight: .5})
			m, r := run(t, c, "drf-topo-backfill-preempt", func(o *sched.Options, s *sim.Options) {
				tc.edit(o)
				s.CheckpointEvery, s.RestartCost = 10*minute, 2*minute
			}, jobs()...)
			r.want(t, map[string]float64{"b1": tc.b1})
			if math.Abs(m.LostGPUHours*60-tc.lost) > 1e-6 {
				t.Errorf("lost %v GPU-minutes, want %v", m.LostGPUHours*60, tc.lost)
			}
			if math.Abs(m.MakespanH*60-tc.makespan) > 1e-6 {
				t.Errorf("last job ended at minute %v, want %v", m.MakespanH*60, tc.makespan)
			}
		})
	}
}

// The jobs of TestBackfillNeverDelaysTheReservedJob. "big" gets its place
// kept only once it has waited: with a limit of 5 minutes "long" has already
// passed it at minute 2, with a limit of 1 minute it has not.
func TestReservationStartsAfterAWait(t *testing.T) {
	for after, want := range map[float64]map[string]float64{
		5: {"long": 2, "short": 3, "big": 32},
		1: {"short": 3, "big": 10, "long": 20},
	} {
		c := cluster(1, 4, model.Team{Name: "a", Quota: 4, Weight: 1})
		_, r := run(t, c, "drf-topo-backfill", func(o *sched.Options, _ *sim.Options) { o.ReserveAfter = after * minute },
			job("first", "a", 0, 2, 10), job("big", "a", 1, 4, 10), job("long", "a", 2, 1, 30), job("short", "a", 3, 1, 5))
		r.want(t, want)
	}
}

// Two 4-GPU nodes with one GPU free on each, and a 2-GPU job at minute 1.
func TestPlacementWaitIsBounded(t *testing.T) {
	for _, tc := range []struct {
		name            string
		xEnds, duration float64
		start           float64
		split           int
	}{
		{"a node frees up in time", 10, 60, 10, 0},
		{"gives up after a fifth of its run", 40, 60, 1 + 12, 1},
		{"a short job hardly waits", 40, 10, 1 + 2, 1},
		{"a long job stops at the cap", 40, 600, 1 + 20, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cluster(2, 4, model.Team{Name: "a", Quota: 8, Weight: 1})
			m, r := run(t, c, "drf-topo-backfill", func(o *sched.Options, _ *sim.Options) {
				o.PlacementWait, o.PlacementWaitShare = 20*minute, 0.2
			}, job("x", "a", 0, 3, tc.xEnds), job("y", "a", 0, 3, 40), job("s", "a", 1, 2, tc.duration))
			r.want(t, map[string]float64{"s": tc.start})
			if m.SplitJobs != tc.split {
				t.Errorf("split jobs = %d, want %d", m.SplitJobs, tc.split)
			}
		})
	}
}

// A 4-GPU job over two 2-GPU nodes counts as split only if it could have used
// the 4-GPU node, which another job holds.
func TestSplitDependsOnTheNodesAJobMayUse(t *testing.T) {
	for gpuType, want := range map[string]int{"": 1, "small": 0} {
		c := cluster(1, 4, model.Team{Name: "a", Quota: 8, Weight: 1})
		c.Nodes[0].GPUType = "big"
		for _, id := range []string{"s1", "s2"} {
			c.Nodes = append(c.Nodes, model.Node{ID: id, GPUs: 2, GPUType: "small", Rack: "r"})
		}
		big, j := job("big", "a", 0, 4, 10), job("j", "a", 1, 4, 10)
		big.GPUType, j.GPUType = "big", gpuType
		m, r := run(t, c, "drf-topo", nil, big, j)
		r.want(t, map[string]float64{"j": 1})
		if m.SplitJobs != want {
			t.Errorf("job of type %q: %d split jobs, want %d", gpuType, m.SplitJobs, want)
		}
	}
}

// A 60-minute job on all four GPUs of node 0, which fails at minute 25 and is
// back at 35. Checkpoints come every 10 minutes and resuming takes 2.
func TestNodeFailure(t *testing.T) {
	for _, tc := range []struct {
		name           string
		nodes          int
		checkpoint     float64
		makespan, lost float64 // minutes, GPU-minutes
	}{
		{"moves to another node", 2, 10, 25 + 2 + 40, (5 + 2) * 4},
		{"waits for the repair", 1, 10, 35 + 2 + 40, (5 + 2) * 4},
		{"starts again without checkpoints", 1, 0, 35 + 60, 25 * 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cluster(tc.nodes, 4, model.Team{Name: "a", Quota: 4, Weight: 1})
			m, _ := run(t, c, "fair", func(_ *sched.Options, o *sim.Options) {
				o.CheckpointEvery, o.RestartCost = tc.checkpoint*minute, 2*minute
				o.Failures = []sim.Failure{{Node: 0, At: 25 * minute, Repair: 10 * minute}}
			}, job("j", "a", 0, 4, 60))
			if m.NodeFailures != 1 || m.FailedRuns != 1 || m.Preemptions != 0 {
				t.Errorf("failures %d, runs hit %d, preemptions %d; want 1, 1, 0", m.NodeFailures, m.FailedRuns, m.Preemptions)
			}
			if math.Abs(m.MakespanH*60-tc.makespan) > 1e-6 {
				t.Errorf("ended at minute %v, want %v", m.MakespanH*60, tc.makespan)
			}
			if math.Abs(m.LostGPUHours*60-tc.lost) > 1e-6 {
				t.Errorf("lost %v GPU-minutes, want %v", m.LostGPUHours*60, tc.lost)
			}
		})
	}
}

// Every policy sees the same failures, and no job is lost to them.
func TestEveryJobSurvivesFailures(t *testing.T) {
	o := trace.DefaultSynth()
	o.Jobs = 400
	tr := trace.Synthetic(o)
	for _, name := range sched.PresetNames() {
		t.Run(name, func(t *testing.T) {
			c := model.UniformCluster("u", 16, 8, "", 4, model.Defaults{})
			c.SetTeamsFromDemand(tr.Demand(), tr.Largest())
			jobs := make([]*model.Job, 0, len(tr.Jobs))
			for _, j := range tr.Jobs {
				cp := *j
				jobs = append(jobs, &cp)
			}
			m, _ := run(t, c, name, func(_ *sched.Options, o *sim.Options) {
				o.CheckpointEvery, o.RestartCost = 3600, 300
				o.NodeMTBF, o.NodeRepair = 20*3600, 2*3600
			}, jobs...)
			if m.NodeFailures == 0 || m.FailedRuns == 0 {
				t.Fatalf("%d node failures hit %d runs; the test needs some", m.NodeFailures, m.FailedRuns)
			}
			if m.Completed != len(jobs)-m.Dropped {
				t.Errorf("%d of %d jobs completed", m.Completed, len(jobs))
			}
		})
	}
}

// Nodes with 3 and 4 free GPUs: a job of three 2-GPU pods fits (one on the
// first, two on the second) and a job of two 4-GPU pods does not.
func TestPodsAreNotCutInPieces(t *testing.T) {
	for _, preset := range []string{"fifo", "fair"} {
		c := cluster(2, 4, model.Team{Name: "a", Quota: 8, Weight: 1})
		twos, fours := job("twos", "a", 1, 6, 10), job("fours", "a", 1, 8, 10)
		twos.PodGPUs, fours.PodGPUs = 2, 4
		_, r := run(t, c, preset, func(o *sched.Options, _ *sim.Options) { o.PlacementWait = 0 }, job("one", "a", 0, 1, 60), twos)
		r.want(t, map[string]float64{"twos": 1})
		perNode := map[int]int{}
		for _, s := range r.slots["twos"] {
			perNode[s.Node]++
		}
		if perNode[0] != 2 || perNode[1] != 4 {
			t.Errorf("%s: GPUs per node %v, want 2 and 4", preset, perNode)
		}
		_, r = run(t, c, preset, nil, job("one", "a", 0, 1, 60), fours)
		r.want(t, map[string]float64{"fours": 60})
	}
}

// The state of a running cluster: a holds six of eight GPUs, two over its
// quota, and b asks for four. a2 saved its work a minute ago, a1 never did.
func TestLiveStatePreemptsAndPlaces(t *testing.T) {
	c := cluster(2, 4, model.Team{Name: "a", Quota: 4, Weight: .5}, model.Team{Name: "b", Quota: 4, Weight: .5})
	po, err := sched.Preset("fair")
	if err != nil {
		t.Fatal(err)
	}
	var started, stopped []string
	st := sim.NewLive(c, sim.DefaultOptions(), 600*minute,
		func(r *sim.Running) { started = append(started, r.Job.ID) },
		func(r *sim.Running) { stopped = append(stopped, r.Job.ID) })
	hold := func(id string, node int, gpus int, savedAt float64) {
		j := job(id, "a", 0, gpus, 900)
		j.Estimate = j.Duration
		st.Hold(j, map[int]int{node: gpus}, 0, savedAt*minute)
	}
	hold("a1", 0, 2, 0)
	hold("a2", 0, 2, 599)
	hold("a3", 1, 2, 0)
	b := job("b1", "b", 0, 4, 60)
	b.Estimate, b.PodGPUs = b.Duration, 2
	st.Enqueue(b)
	sched.New(po).Round(st)
	if !reflect.DeepEqual(stopped, []string{"a2"}) || !reflect.DeepEqual(started, []string{"b1"}) {
		t.Errorf("stopped %v, started %v; want a2 stopped and b1 started", stopped, started)
	}
	if st.FreeGPUs != 0 || st.Queued() != 0 {
		t.Errorf("%d GPUs free and %d jobs queued, want none", st.FreeGPUs, st.Queued())
	}
}

// live sets up nodes of four GPUs held by jobs of team a, each saved some
// minutes ago, and runs one round for a job of team b.
func live(t *testing.T, nodes int, quotaA int, held []heldJob, want *model.Job) (stopped, started []string, st *sim.State) {
	t.Helper()
	c := cluster(nodes, 4, model.Team{Name: "a", Quota: quotaA, Weight: .5}, model.Team{Name: "b", Quota: 4*nodes - quotaA, Weight: .5})
	po, err := sched.Preset("fair")
	if err != nil {
		t.Fatal(err)
	}
	st = sim.NewLive(c, sim.DefaultOptions(), 600*minute,
		func(r *sim.Running) { started = append(started, r.Job.ID) },
		func(r *sim.Running) { stopped = append(stopped, r.Job.ID) })
	for _, h := range held {
		j := job(h.id, "a", 0, h.gpus, 900)
		j.Estimate = j.Duration
		st.Hold(j, map[int]int{h.node: h.gpus}, 0, (600-h.savedAgo)*minute)
	}
	want.Estimate = want.Duration
	st.Enqueue(want)
	sched.New(po).Round(st)
	return stopped, started, st
}

type heldJob struct {
	id         string
	node, gpus int
	savedAgo   float64
}

// A 4-GPU pod needs a whole node. Stopping x, the cheapest, would free enough
// GPUs in total but no node; stopping y clears node 1.
func TestPreemptionClearsANode(t *testing.T) {
	held := []heldJob{{"x", 0, 2, 1}, {"y", 1, 2, 2}, {"z", 0, 2, 3}}
	pod := job("pod", "b", 0, 4, 60)
	pod.PodGPUs = 4
	stopped, started, st := live(t, 2, 4, held, pod)
	if !reflect.DeepEqual(stopped, []string{"y"}) || !reflect.DeepEqual(started, []string{"pod"}) {
		t.Errorf("stopped %v, started %v; want y stopped and pod started", stopped, started)
	}
	if st.FreeGPUs != 0 {
		t.Errorf("%d GPUs free, want 0", st.FreeGPUs)
	}
}

// No node can be cleared without taking a below its quota, so nothing stops.
func TestPreemptionStopsNothingInVain(t *testing.T) {
	held := []heldJob{{"x", 0, 1, 1}, {"y", 1, 3, 2}, {"z", 0, 3, 3}}
	pod := job("pod", "b", 0, 4, 60)
	pod.PodGPUs = 4
	stopped, started, st := live(t, 2, 5, held, pod)
	if len(stopped) != 0 || len(started) != 0 {
		t.Errorf("stopped %v, started %v; want nothing", stopped, started)
	}
	if st.FreeGPUs != 1 {
		t.Errorf("%d GPUs free, want 1 as before", st.FreeGPUs)
	}
}

// Two 4-GPU pods need two whole nodes of three; w is needed, x and y are not.
func TestPreemptionForSeveralPodsSparesOthers(t *testing.T) {
	held := []heldJob{{"x", 0, 1, 1}, {"w", 1, 1, 2}, {"y", 0, 3, 3}}
	pods := job("pods", "b", 0, 8, 60)
	pods.PodGPUs = 4
	stopped, started, _ := live(t, 3, 3, held, pods)
	if !reflect.DeepEqual(stopped, []string{"w"}) || !reflect.DeepEqual(started, []string{"pods"}) {
		t.Errorf("stopped %v, started %v; want w stopped and pods started", stopped, started)
	}
}

// Nodes 0 and 1 each have two GPUs free, so a 4-GPU pod has to wait for "a"
// to end at minute 10 on node 0. "long" may use node 1 meanwhile, but its twin
// has only node 0 left and would be in the way.
func TestReservationKeepsANodeForAPod(t *testing.T) {
	c := cluster(2, 4, model.Team{Name: "t", Quota: 8, Weight: 1})
	pod := job("pod", "t", 1, 4, 10)
	pod.PodGPUs = 4
	_, r := run(t, c, "drf-topo-backfill", nil,
		job("a", "t", 0, 2, 10), job("a-fill", "t", 0, 2, 0.5), job("b", "t", 0, 2, 60),
		pod, job("long", "t", 2, 2, 60), job("twin", "t", 2, 2, 60), job("short", "t", 3, 2, 5))
	r.want(t, map[string]float64{"pod": 10, "long": 2, "short": 3, "twin": 20})
}

// The dearest decision: 5,000 full nodes of 8 GPUs, and a job that has to stop
// others before it can start. Team a holds 20,000 jobs of 2 GPUs, far over its
// quota. In vain: every node also has a job that would lose too much work, so
// after looking at all the others nothing may stop.
func BenchmarkPreemption(b *testing.B) {
	for name, want := range map[string]struct{ gpus, perPod, started int }{
		"one pod": {8, 8, 1}, "four pods": {32, 8, 1}, "four pods in vain": {32, 8, 0},
	} {
		b.Run(name, func(b *testing.B) {
			po, err := sched.Preset("fair")
			if err != nil {
				b.Fatal(err)
			}
			for range b.N {
				b.StopTimer()
				c := model.UniformCluster("big", 5000, 8, "", 16, model.Defaults{})
				c.Teams = []model.Team{{Name: "a", Quota: 20000, Weight: .5}, {Name: "b", Quota: 20000, Weight: .5}}
				started := 0
				st := sim.NewLive(c, sim.DefaultOptions(), 60*minute, func(*sim.Running) { started++ }, func(*sim.Running) {})
				for n := range 5000 {
					for k := range 4 {
						j := job(fmt.Sprintf("a%d-%d", n, k), "a", 0, 2, 900)
						j.Estimate = j.Duration
						start := float64((n*7+k*3)%50) * minute
						if want.started == 0 && k == 0 {
							start = -600 * minute
						}
						st.Hold(j, map[int]int{n: 2}, start, 0)
					}
				}
				j := job("b", "b", 0, want.gpus, 60)
				j.PodGPUs, j.Estimate = want.perPod, j.Duration
				st.Enqueue(j)
				p := sched.New(po)
				b.StartTimer()
				p.Round(st)
				if started != want.started {
					b.Fatalf("%d jobs started, want %d", started, want.started)
				}
			}
		})
	}
}

// Keeping a place on the same full cluster for a job of four 8-GPU pods that
// has waited 13 hours, while another waits behind it. Every job ends at its
// own time, and a node is only free when all four of its jobs have ended.
func BenchmarkReservation(b *testing.B) {
	po, err := sched.Preset("fair")
	if err != nil {
		b.Fatal(err)
	}
	c := model.UniformCluster("big", 5000, 8, "", 16, model.Defaults{})
	c.Teams = []model.Team{{Name: "a", Quota: 40000, Weight: 1}}
	st := sim.NewLive(c, sim.DefaultOptions(), 0, func(*sim.Running) { b.Fatal("a job started") }, func(*sim.Running) { b.Fatal("a job stopped") })
	for n := range 5000 {
		for k := range 4 {
			if n < 2 && k == 0 {
				continue // two GPUs free on each of two nodes, too few for a 4-GPU pod
			}
			j := job(fmt.Sprintf("a%d-%d", n, k), "a", 0, 2, 900)
			j.Estimate = 3600 + float64((n*4+k)*7919%20000)
			st.Hold(j, map[int]int{n: 2}, 0, 0)
		}
	}
	first, second := job("first", "a", -13*60, 32, 60), job("second", "a", -60, 4, 6000)
	first.PodGPUs, second.PodGPUs = 8, 4
	first.Estimate, second.Estimate = first.Duration, second.Duration
	st.Enqueue(first)
	st.Enqueue(second)
	p := sched.New(po)
	b.ResetTimer()
	for range b.N {
		p.Round(st)
	}
}
