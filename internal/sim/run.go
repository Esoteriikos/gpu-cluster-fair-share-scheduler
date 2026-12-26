package sim

import (
	"container/heap"
	"fmt"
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
	Idle          IdleOptions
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
	evArrival eventKind = iota
	evCompletion
	evTick
)

type event struct {
	t    float64
	kind eventKind
	seq  int
	job  *model.Job
	run  *Running
	gen  int
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].t != h[j].t {
		return h[i].t < h[j].t
	}
	if h[i].kind != h[j].kind {
		// completions before arrivals before ticks at the same instant
		return h[i].kind > h[j].kind || (h[i].kind == evCompletion)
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
		if j.GPUs <= st.MaxNodeGPUs() {
			m.SingleNodeCapable++
		}
		assignIdle(j, opts.Idle, rng)
		push(&event{t: j.Submit, kind: evArrival, job: j})
	}
	st.onStart = func(r *Running) {
		startIdle(r, st.Now)
		push(&event{t: r.End, kind: evCompletion, run: r, gen: r.gen})
	}
	if len(jobs) > 0 {
		push(&event{t: jobs[0].Submit + opts.Tick, kind: evTick})
	}

	arrivalsLeft := len(jobs)
	for h.Len() > 0 {
		e := heap.Pop(h).(*event)
		// Stop ticking once nothing is queued or running and no arrivals remain.
		if e.kind == evTick && st.Queued() == 0 && len(st.Running) == 0 && h.Len() == 0 {
			break
		}
		m.advance(e.t)
		st.Now = e.t
		dirty := false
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
			if r.gen != e.gen || st.Running[r.Job.ID] != r {
				break // preempted or reclaimed; stale event
			}
			st.complete(r)
			dirty = true
		case evTick:
			if h.Len() > 0 || st.Queued() > 0 || len(st.Running) > 0 {
				push(&event{t: st.Now + opts.Tick, kind: evTick})
			}
			checkStarvation(st)
			if sampleIdle(st) {
				dirty = true
			}
			dirty = dirty || st.Queued() > 0
		}
		// Coalesce events at the same instant before scheduling.
		if h.Len() > 0 && (*h)[0].t == st.Now && (*h)[0].kind != evTick {
			if dirty {
				m.snapshot(st)
			}
			continue
		}
		if dirty {
			st.BlockedByFragmentation = false
			s.Round(st)
			m.Rounds++
			if st.BlockedByFragmentation {
				m.FragmentationBlocks++
			}
		}
		m.snapshot(st)
		// Nothing left that could free GPUs: whatever is still queued can
		// never start under this policy (for example a job larger than its
		// team's hard quota). Stop and report it.
		if arrivalsLeft == 0 && len(st.Running) == 0 && st.Queued() > 0 {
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
	for _, ts := range st.TeamList {
		if len(ts.Queue) == 0 || ts.Usage.GPU >= float64(ts.Team.Quota) {
			continue
		}
		for _, j := range ts.Queue {
			wait := st.Now - j.Submit
			if wait <= st.Opts.StarveFloor {
				break // queue is ordered by submit within a priority; later jobs waited less
			}
			if st.Metrics.starvedFlag == nil {
				st.Metrics.starvedFlag = map[string]bool{}
			}
			if st.Metrics.starvedFlag[j.ID] {
				continue
			}
			if wait > st.Opts.StarveFactor*j.Estimate {
				st.Metrics.starvedFlag[j.ID] = true
				ts.Starved++
			}
		}
	}
}

func lognormal(rng *rand.Rand, sigma float64) float64 {
	return expf(rng.NormFloat64() * sigma)
}
