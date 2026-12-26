// Package sched implements the scheduling policies compared in this project.
// One Policy type is configured by Options; the named presets in Presets
// are the five schedulers PLAN.md describes.
package sched

import (
	"container/heap"
	"fmt"
	"sort"
	"strings"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
)

// Options select the pieces of a policy.
type Options struct {
	Name string `json:"name"`
	// Order is "fifo" (submit order) or "drf" (weighted dominant resource
	// fairness with priority aging).
	Order string `json:"order"`
	// HardQuota caps a team at its quota even when GPUs are free.
	HardQuota bool `json:"hard_quota"`
	// SkipBlocked passes over any job that cannot start and tries the next,
	// with no reservation for the one passed over. This is how the default
	// Kubernetes scheduler treats a pod it cannot place.
	SkipBlocked bool `json:"skip_blocked"`
	// Topology scores placements by node, NVLink domain and rack locality;
	// off means first fit.
	Topology bool `json:"topology"`
	// Backfill lets jobs behind a blocked head start when they finish
	// before the head's reservation or leave it enough GPUs.
	Backfill bool `json:"backfill"`
	// ReserveAfter is how many seconds a blocked job waits before the
	// scheduler keeps a place for it. Until then later jobs may pass it.
	ReserveAfter float64 `json:"reserve_after_s"`
	// PlacementWait is the longest, in seconds, that a job which fits on one
	// node is held back when only a split placement is free.
	// PlacementWaitShare also limits it to a share of the job's estimate, so
	// a short job never waits longer than the split would have cost it.
	PlacementWait      float64 `json:"placement_wait_s"`
	PlacementWaitShare float64 `json:"placement_wait_share"`
	// Preempt lets a team below its quota take GPUs from teams above theirs.
	Preempt bool `json:"preempt"`

	// AgingPerHour lowers a job's DRF score by this much per hour waited.
	// When weights are quota shares, a weighted share of 1.0 is a team
	// holding exactly its quota, so 0.02 per hour means a day of waiting
	// makes up for holding half a quota more than another team.
	AgingPerHour float64 `json:"aging_per_hour"`
	// PriorityBoost lowers the score by this much per priority level.
	PriorityBoost float64 `json:"priority_boost"`
	// Window is how many queued jobs a round looks at past a blocked one.
	Window int `json:"window"`
	// MinRuntime protects a job from preemption for its first seconds of
	// running; MaxPreemptions caps how often one job can be preempted.
	MinRuntime     float64 `json:"min_runtime_s"`
	MaxPreemptions int     `json:"max_preemptions"`
	// CheapVictims stops the jobs that lose least since their last
	// checkpoint, instead of the youngest.
	CheapVictims bool `json:"cheap_victims"`
	// Payback allows a preemption only when it wastes at most this many
	// GPU-hours for each GPU-hour the waiting job gains by starting now
	// rather than at its reservation. Zero means no such limit.
	Payback float64 `json:"payback"`
	// MaxLoss protects a job that would waste more than this many seconds
	// per GPU if it were stopped now. Zero means no such limit.
	MaxLoss float64 `json:"max_loss_s"`
}

// Presets are the schedulers compared in PLAN.md.
var Presets = []Options{
	{Name: "fifo", Order: "fifo", HardQuota: true, SkipBlocked: true},
	{Name: "drf", Order: "drf"},
	{Name: "drf-topo", Order: "drf", Topology: true},
	{Name: "drf-topo-backfill", Order: "drf", Topology: true, Backfill: true},
	{Name: "drf-topo-backfill-preempt", Order: "drf", Topology: true, Backfill: true, Preempt: true},
}

// PresetNames lists the preset names in order.
func PresetNames() []string {
	var n []string
	for _, p := range Presets {
		n = append(n, p.Name)
	}
	return n
}

// Preset returns a named preset with defaults filled in.
func Preset(name string) (Options, error) {
	for _, p := range Presets {
		if p.Name == name || (name == "full" && p.Preempt) {
			return withDefaults(p), nil
		}
	}
	return Options{}, fmt.Errorf("unknown scheduler %q; known: %s", name, strings.Join(PresetNames(), ", "))
}

func withDefaults(o Options) Options {
	o.AgingPerHour = 0.02
	o.PriorityBoost = 0.5
	o.Window = 1024
	o.MinRuntime = 600
	o.MaxPreemptions = 2
	return o
}

// Policy is a Scheduler built from Options.
type Policy struct {
	Opts Options
	// splitSince is when each held job was first offered only a split.
	splitSince map[string]float64
}

// New builds a policy from options, normally a Preset with changes.
func New(o Options) *Policy { return &Policy{Opts: o, splitSince: map[string]float64{}} }

// Name implements sim.Scheduler.
func (p *Policy) Name() string { return p.Opts.Name }

type candidate struct {
	job   *model.Job
	team  *sim.TeamState
	score float64
}

// ranker hands out queued jobs in policy order, one at a time, because most
// rounds only need the first. Within a team the queue is already ordered by
// priority, then submit time. Across teams FIFO merges by submit time and DRF
// picks the lowest weighted dominant share, less aging and priority boosts.
// Jobs their team's quota blocks are left out.
type ranker struct {
	p      *Policy
	st     *sim.State
	idx    []int
	shares []float64
}

func (p *Policy) rank(st *sim.State) *ranker {
	r := &ranker{p: p, st: st, idx: make([]int, len(st.TeamList)), shares: make([]float64, len(st.TeamList))}
	for i, ts := range st.TeamList {
		r.shares[i] = ts.Share(st.Cap)
	}
	return r
}

// peek is team i's next job that its quota allows, or nil.
func (r *ranker) peek(i int) *model.Job {
	ts := r.st.TeamList[i]
	for r.idx[i] < len(ts.Queue) {
		j := ts.Queue[r.idx[i]]
		if !r.p.quotaBlocked(ts, j) {
			return j
		}
		if !r.p.Opts.SkipBlocked || r.idx[i] >= r.p.Opts.Window {
			r.idx[i] = len(ts.Queue) // order holds inside a team: its later jobs wait too
			break
		}
		r.idx[i]++
	}
	return nil
}

func (r *ranker) next() (candidate, bool) {
	var best candidate
	at := -1
	for i, ts := range r.st.TeamList {
		j := r.peek(i)
		if j == nil {
			continue
		}
		score := j.Submit
		if r.p.Opts.Order != "fifo" {
			wait := (r.st.Now - j.Submit) / 3600
			score = r.shares[i] - r.p.Opts.AgingPerHour*wait - r.p.Opts.PriorityBoost*float64(j.Priority)
		}
		if at < 0 || score < best.score || (score == best.score && j.Submit < best.job.Submit) {
			at, best = i, candidate{job: j, team: ts, score: score}
		}
	}
	if at < 0 {
		return best, false
	}
	r.idx[at]++
	return best, true
}

// quotaBlocked says the team may not take this job's GPUs now.
func (p *Policy) quotaBlocked(ts *sim.TeamState, j *model.Job) bool {
	after := ts.Usage.GPU + float64(j.GPUs)
	if p.Opts.HardQuota && after > float64(ts.Team.Quota) {
		return true
	}
	if ts.Team.BorrowCap > 0 && after > float64(ts.Team.BorrowCap) {
		return true
	}
	return false
}

// Round implements sim.Scheduler. Each pass starts at most one job, then
// ranks again, because starting a job changes its team's share.
func (p *Policy) Round(st *sim.State) {
	for p.pass(st) {
	}
}

func (p *Policy) pass(st *sim.State) bool {
	if st.Queued() == 0 {
		return false
	}
	r := p.rank(st)
	var reserved *model.Job // the blocked job that later ones may not delay
	var res *reservation
	for n := 0; n < p.Opts.Window; n++ {
		c, ok := r.next()
		if !ok {
			return false
		}
		held := false
		if st.FreeFor(c.job) >= c.job.GPUs {
			if reserved != nil {
				if res == nil {
					v := p.reservation(st, reserved)
					res = &v
				}
				if !p.backfillOK(st, *res, reserved, c.job) {
					continue
				}
			}
			if slots, ok := p.place(st, c.job); ok {
				if held = p.holdForPlacement(st, c.job, slots); !held {
					delete(p.splitSince, c.job.ID)
					st.Start(c.job, slots)
					return true
				}
			}
		}
		if n == 0 && !held && p.Opts.Preempt && p.preemptFor(st, &c) {
			return true
		}
		if st.FreeGPUs == 0 || !p.Opts.Backfill && !p.Opts.SkipBlocked {
			return false
		}
		// A held job could start now, so it needs no place kept.
		if p.Opts.Backfill && reserved == nil && !held && st.Now-c.job.Submit >= p.Opts.ReserveAfter {
			reserved = c.job
		}
	}
	return false
}

// holdForPlacement says whether to leave a job queued because the free GPUs
// would split it over nodes and it has not yet waited long enough for better.
func (p *Policy) holdForPlacement(st *sim.State, j *model.Job, slots []sim.Slot) bool {
	limit := min(p.Opts.PlacementWait, p.Opts.PlacementWaitShare*j.Estimate)
	if limit <= 0 || !st.Splits(j, slots) {
		return false
	}
	since, ok := p.splitSince[j.ID]
	if !ok {
		since = st.Now
		p.splitSince[j.ID] = since
	}
	return st.Now-since < limit
}

// reservation is the earliest time the blocked head job is expected to have
// enough GPUs, and how many will be free then.
type reservation struct {
	at   float64
	free int
	ok   bool
}

type release struct {
	t float64
	g int
}

type releases []release

func (h releases) Len() int           { return len(h) }
func (h releases) Less(a, b int) bool { return h[a].t < h[b].t }
func (h releases) Swap(a, b int)      { h[a], h[b] = h[b], h[a] }
func (h *releases) Push(x any)        { *h = append(*h, x.(release)) }
func (h *releases) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func (p *Policy) reservation(st *sim.State, head *model.Job) reservation {
	free := st.FreeFor(head)
	rels := make(releases, 0, len(st.Running))
	for _, r := range st.Running {
		if usable(r, head) {
			end := r.EstimatedEnd()
			if end <= st.Now {
				// Past its estimate: expect it to run as long again. Counting
				// it as free now would show a surplus that is not there and
				// let backfill pass the reserved job for as long as it lasts.
				end = st.Now + (st.Now - r.Start)
			}
			rels = append(rels, release{t: end, g: r.Job.GPUs})
		}
	}
	// Only the first few releases matter, so a heap beats sorting them all.
	heap.Init(&rels)
	for len(rels) > 0 {
		r := heap.Pop(&rels).(release)
		free += r.g
		if free < head.GPUs {
			continue
		}
		// Count everything released at the same moment.
		for len(rels) > 0 && rels[0].t == r.t {
			free += heap.Pop(&rels).(release).g
		}
		return reservation{at: r.t, free: free, ok: true}
	}
	return reservation{}
}

// usable says whether a running job's GPUs are of a type job j can use.
func usable(r *sim.Running, j *model.Job) bool {
	return j.GPUType == "" || r.GPUType == j.GPUType
}

// backfillOK is the EASY rule: a job may pass the blocked head if it should
// finish before the head's reservation, or if the head still has enough
// GPUs at that time with this job running.
func (p *Policy) backfillOK(st *sim.State, res reservation, head, j *model.Job) bool {
	if head.GPUType != "" && j.GPUType != "" && head.GPUType != j.GPUType {
		return true // they never compete for the same GPUs
	}
	if !res.ok {
		return false
	}
	return st.Now+j.Estimate <= res.at || res.free-j.GPUs >= head.GPUs
}

// preemptFor tries to free GPUs for a head job whose team is below quota by
// stopping jobs of teams above theirs. It never takes a team below its
// quota, never stops a job in its first MinRuntime seconds or more than
// MaxPreemptions times. Lowest priority goes first; among equals the youngest
// or, with CheapVictims, the one that loses least per GPU. Returns true if
// the head job was started.
func (p *Policy) preemptFor(st *sim.State, head *candidate) bool {
	j := head.job
	ts := head.team
	if ts.Usage.GPU+float64(j.GPUs) > float64(ts.Team.Quota) {
		return false // the team would exceed its guarantee; no claim
	}
	// Cheap test first: no team can be taken below its quota, so the excess
	// is the most that preemption could ever free.
	need := j.GPUs - st.FreeFor(j)
	excess := 0.0
	for _, t := range st.TeamList {
		if t != ts && t.OverQuota() {
			excess += t.Usage.GPU - float64(t.Team.Quota)
		}
	}
	if excess < float64(need) {
		return false
	}
	type victim struct {
		*sim.Running
		cost float64 // seconds wasted per GPU
	}
	var victims []victim
	for _, r := range st.Running {
		if r.Team == ts || !r.Team.OverQuota() || !usable(r, j) ||
			st.Now-r.Start < p.Opts.MinRuntime || r.Job.Preemptions() >= p.Opts.MaxPreemptions {
			continue
		}
		cost := st.StopCost(r)
		if p.Opts.MaxLoss > 0 && cost > p.Opts.MaxLoss {
			continue
		}
		victims = append(victims, victim{r, cost})
	}
	sort.Slice(victims, func(a, b int) bool {
		x, y := victims[a], victims[b]
		if x.Job.Priority != y.Job.Priority {
			return x.Job.Priority < y.Job.Priority
		}
		if p.Opts.CheapVictims && x.cost != y.cost {
			return x.cost < y.cost
		}
		if x.Start != y.Start {
			return x.Start > y.Start
		}
		return x.Job.ID < y.Job.ID
	})
	// Check we can gather enough before touching anything.
	gather := 0
	over := map[*sim.TeamState]float64{}
	var chosen []victim
	for _, v := range victims {
		if gather >= need {
			break
		}
		if _, ok := over[v.Team]; !ok {
			over[v.Team] = v.Team.Usage.GPU - float64(v.Team.Team.Quota)
		}
		if over[v.Team] < float64(v.Job.GPUs) {
			continue // would push the victim's team below its guarantee
		}
		over[v.Team] -= float64(v.Job.GPUs)
		chosen = append(chosen, v)
		gather += v.Job.GPUs
	}
	if gather < need {
		return false
	}
	if p.Opts.CheapVictims {
		// A large late pick can make earlier ones unnecessary.
		kept := chosen[:0]
		for _, v := range chosen {
			if gather-v.Job.GPUs >= need {
				gather -= v.Job.GPUs
				continue
			}
			kept = append(kept, v)
		}
		chosen = kept
	}
	if p.Opts.Payback > 0 {
		waste := 0.0
		for _, v := range chosen {
			waste += v.cost * float64(v.Job.GPUs)
		}
		res := p.reservation(st, j)
		if res.ok && waste > p.Opts.Payback*(res.at-st.Now)*float64(j.GPUs) {
			return false
		}
	}
	for _, v := range chosen {
		st.Preempt(v.Running)
	}
	slots, ok := p.place(st, j)
	if ok {
		st.Start(j, slots)
	}
	return ok
}
