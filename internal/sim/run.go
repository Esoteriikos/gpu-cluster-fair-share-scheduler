package sim

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

// Scheduler is one policy. Round runs whenever the state changed (an
// arrival, a completion, a preemption or a tick) and starts or preempts
// jobs through the State methods.
type Scheduler interface {
	Name() string
	Round(st *State)
}

// Options control the simulator, not the policy.
type Options struct {
	// Tick is the interval in seconds between periodic rounds; aging,
	// starvation checks and idle sampling happen on ticks.
	Tick float64 `json:"tick_s"`
	// StarveFloor and StarveFactor define a starvation event: a queued job
	// whose wait exceeds both the floor and factor times its estimate while
	// its team is below quota.
	StarveFloor  float64 `json:"starve_floor_s"`
	StarveFactor float64 `json:"starve_factor"`
	// EstimateSigma is the log-normal spread of duration estimates; zero
	// means exact estimates.
	EstimateSigma float64 `json:"estimate_sigma"`
	Seed          int64   `json:"seed"`
	// SpreadPenalty stretches the run of a job that fits on one node but was
	// placed across several: 0.2 means 20% longer. Zero measures scheduling
	// alone.
	SpreadPenalty float64 `json:"spread_penalty"`
	// CheckpointEvery is how much of its own run a job completes between
	// checkpoints, in seconds. A stopped job goes back to the last one; zero
	// means none are written and it starts the run again.
	CheckpointEvery float64 `json:"checkpoint_every_s"`
	// RestartCost is the time a job holds its GPUs without making progress
	// when it resumes from the middle: loading the checkpoint and warming up.
	RestartCost float64     `json:"restart_cost_s"`
	Idle        IdleOptions `json:"idle"`
	// NodeMTBF is the mean time between failures of one node, in seconds, and
	// NodeRepair how long it stays down. Zero means nodes never fail. Failures
	// lists more of them, at fixed times.
	NodeMTBF   float64   `json:"node_mtbf_s"`
	NodeRepair float64   `json:"node_repair_s"`
	Failures   []Failure `json:"-"`
	// Observer, if set, is told everything that happens.
	Observer Observer `json:"-"`
	// MaxJobs stops after this many arrivals; zero means all.
	MaxJobs int `json:"max_jobs,omitempty"`
}

// DefaultOptions are the level 1 defaults.
func DefaultOptions() Options {
	return Options{
		Tick: 60, StarveFloor: 4 * 3600, StarveFactor: 2, Seed: 1,
		Idle: DefaultIdleOptions(),
	}
}

type eventKind int

const (
	// In the order they are handled at the same instant.
	evCompletion eventKind = iota
	evArrival
	evRepair
	evFail
	evTick
)

type event struct {
	t    float64
	kind eventKind
	seq  int
	job  *model.Job
	run  *Running
	node int
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].t != h[j].t {
		return h[i].t < h[j].t
	}
	if h[i].kind != h[j].kind {
		return h[i].kind < h[j].kind
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x interface{}) { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() interface{} {
	old := *h
	n := len(old)
	e := old[n-1]
	*h = old[:n-1]
	return e
}

// Run simulates the trace on the cluster under one scheduler.
func Run(c *model.Cluster, t *trace.Trace, s Scheduler, opts Options) (*Metrics, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if len(c.Teams) == 0 {
		return nil, fmt.Errorf("cluster has no teams; use `gpusched cluster` to derive them from the trace")
	}
	if opts.Tick <= 0 {
		opts.Tick = 60
	}
	st := newState(c, opts)
	m := newMetrics()
	m.Scheduler = s.Name()
	m.Trace = t.Source
	m.Cluster = c.Name
	m.GPUs = c.TotalGPUs()
	m.Settings = opts
	st.Metrics = m
	rng := rand.New(rand.NewSource(opts.Seed))

	jobs := t.Jobs
	if opts.MaxJobs > 0 && opts.MaxJobs < len(jobs) {
		jobs = jobs[:opts.MaxJobs]
	}
	m.Jobs = len(jobs)
	m.TraceSpanH = (&trace.Trace{Jobs: jobs}).Span() / 3600
	if opts.Observer != nil {
		for i, j := range jobs {
			j.Seq = i
		}
		st.observe(opts.Observer, len(jobs))
	}
	jobsByTeam := map[string]int{}
	demandByTeam := map[string]float64{}
	h := &eventHeap{}
	seq := 0
	push := func(e *event) {
		seq++
		e.seq = seq
		heap.Push(h, e)
	}
	for _, j := range jobs {
		jobsByTeam[j.Team]++
		demandByTeam[j.Team] += float64(j.GPUs) * j.Duration
		if opts.EstimateSigma > 0 {
			j.Estimate = j.Duration * lognormal(rng, opts.EstimateSigma)
		} else {
			j.Estimate = j.Duration
		}
		push(&event{t: j.Submit, kind: evArrival, job: j})
	}
	st.onStart = func(r *Running) {
		push(&event{t: r.End, kind: evCompletion, run: r})
	}
	if len(jobs) > 0 {
		push(&event{t: jobs[0].Submit + opts.Tick, kind: evTick})
		m.begin(jobs[0].Submit, jobs[len(jobs)-1].Submit)
	}
	failures := opts.Failures
	if opts.NodeMTBF > 0 {
		failures = append(failures[:len(failures):len(failures)], RandomFailures(c, m.windowStart, m.windowEnd, opts.NodeMTBF, opts.NodeRepair, opts.Seed)...)
	}
	for _, f := range failures {
		push(&event{t: f.At, kind: evFail, node: f.Node})
		push(&event{t: f.At + f.Repair, kind: evRepair, node: f.Node})
	}

	arrivalsLeft := len(jobs)
	st.onReturn = func(j *model.Job, at float64) {
		arrivalsLeft++
		push(&event{t: at, kind: evArrival, job: j})
	}
	dirty := false // state changed since the last round
	for h.Len() > 0 {
		e := heap.Pop(h).(*event)
		// Stop ticking once nothing is queued or running and no arrivals remain.
		if e.kind == evTick && st.Queued() == 0 && len(st.Running) == 0 && h.Len() == 0 {
			break
		}
		m.advance(e.t)
		st.Now = e.t
		switch e.kind {
		case evArrival:
			arrivalsLeft--
			if !st.Fits(e.job) {
				m.Dropped++
				break
			}
			st.Enqueue(e.job)
			dirty = true
		case evCompletion:
			r := e.run
			if r.dead {
				break // preempted or reclaimed; stale event
			}
			st.complete(r)
			dirty = true
		case evFail:
			st.failNode(e.node)
			dirty = true
		case evRepair:
			st.repairNode(e.node)
			dirty = true
		case evTick:
			if h.Len() > 0 || st.Queued() > 0 || len(st.Running) > 0 {
				push(&event{t: st.Now + opts.Tick, kind: evTick})
			}
			// Aging, reservations and preemption limits move with time, so a
			// backlog is worth another look even when nothing changed.
			dirty = dirty || st.Queued() > 0
		}
		// Coalesce events at the same instant before scheduling.
		if h.Len() > 0 && (*h)[0].t == st.Now {
			continue
		}
		if dirty {
			s.Round(st)
			m.Rounds++
			dirty = false
		}
		// Look at the cluster after the round, so a job that just started is
		// not counted as waiting.
		if e.kind == evTick {
			checkStarvation(st)
			if sampleIdle(st) {
				s.Round(st)
				m.Rounds++
			}
		}
		m.snapshot(st)
		// Nothing left that could free GPUs: whatever is still queued can
		// never start under this policy (for example a job larger than its
		// team's hard quota). Stop and report it.
		if arrivalsLeft == 0 && len(st.Running) == 0 && st.Queued() > 0 && st.downGPUs == 0 {
			break
		}
	}
	m.advance(st.Now)
	m.NeverStarted = st.Queued()
	m.finish(st, jobsByTeam, demandByTeam)
	return m, nil
}

// checkStarvation flags queued jobs that have waited past the threshold
// while their team sits below quota. Each job is flagged once.
func checkStarvation(st *State) {
	// The threshold is hours, so a look every ten minutes is fine enough, and
	// a long backlog makes this the most expensive part of a run otherwise.
	if st.Now-st.lastStarveCheck < 600 {
		return
	}
	st.lastStarveCheck = st.Now
	for _, ts := range st.TeamList {
		if len(ts.Queue) == 0 || ts.Usage.GPU >= float64(ts.Team.Quota) {
			continue
		}
		for _, j := range ts.Queue {
			wait := st.Now - j.Submit
			if wait <= st.Opts.StarveFloor {
				continue
			}
			if wait > st.Opts.StarveFactor*j.Estimate && j.MarkStarved() {
				ts.Starved++
			}
		}
	}
}

func lognormal(rng *rand.Rand, sigma float64) float64 {
	return math.Exp(rng.NormFloat64() * sigma)
}
