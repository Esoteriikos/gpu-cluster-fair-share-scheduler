// Package sched implements the scheduling policies compared in this project.
// One Policy type is configured by Options; the named presets in Presets
// are the schedulers the results compare.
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
	// MaxLoss protects a job that would waste more than this many seconds
	// per GPU if it were stopped now. Zero means no such limit.
	MaxLoss float64 `json:"max_loss_s"`
}

// Presets are the schedulers the results compare, each adding one piece.
var Presets = []Options{
	{Name: "fifo", Order: "fifo", HardQuota: true, SkipBlocked: true},
	{Name: "drf", Order: "drf"},
	{Name: "drf-topo", Order: "drf", Topology: true},
	{Name: "drf-topo-backfill", Order: "drf", Topology: true, Backfill: true},
	{Name: "drf-topo-backfill-preempt", Order: "drf", Topology: true, Backfill: true, Preempt: true},
	// Everything together, with a limit on what each rule may cost: a place
	// is kept only for jobs that have waited half a day, a split placement is
	// refused for at most four hours or a fifth of the run, and no job is
	// stopped if that wastes more than an hour of its work.
	{Name: "fair", Order: "drf", Topology: true, Backfill: true, Preempt: true,
		ReserveAfter: 12 * 3600, PlacementWait: 4 * 3600, PlacementWaitShare: 0.2, CheapVictims: true, MaxLoss: 3600},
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
		if p.Name == name {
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
	// rest says why the jobs the last pass did not reach have to wait.
	rest       sim.Why
	restBehind *model.Job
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
	st.EndRound(func(ts *sim.TeamState, j *model.Job) (sim.Why, *model.Job) {
		if p.quotaBlocked(ts, j) {
			return sim.WhyQuota, nil
		}
		return p.rest, p.restBehind
	})
}

func (p *Policy) pass(st *sim.State) bool {
	if st.Queued() == 0 {
		return false
	}
	r := p.rank(st)
	var reserved *model.Job // the blocked job that later ones may not delay
	var res *reservation
	p.rest, p.restBehind = sim.WhyQuota, nil
	for n := 0; n < p.Opts.Window; n++ {
		c, ok := r.next()
		if !ok {
			return false
		}
		held := false
		why, behind := sim.WhyGPUs, (*model.Job)(nil)
		if st.FreeFor(c.job) >= c.job.GPUs {
			why = sim.WhyNode
			if reserved != nil {
				if res == nil {
					v := p.reservation(st, reserved)
					res = &v
				}
				if res.nodes == nil && !p.backfillOK(st, *res, reserved, c.job) {
					st.Explain(c.job, sim.WhyReserved, reserved)
					continue
				}
			}
			// A job that would still run then must leave the reserved GPUs alone.
			var hidden []sim.Slot
			if reserved != nil && st.Now+c.job.Estimate > res.at {
				for node, spare := range res.nodes {
					hidden = append(hidden, st.Take(node, st.Nodes[node].FreeCount-spare)...)
				}
			}
			slots, ok := p.place(st, c.job)
			st.Free(hidden)
			if len(hidden) > 0 {
				why, behind = sim.WhyReserved, reserved
			}
			if ok {
				if held = p.holdForPlacement(st, c.job, slots); !held {
					delete(p.splitSince, c.job.ID)
					st.Start(c.job, slots)
					return true
				}
				why, behind = sim.WhyPlacement, nil
			}
		}
		if n == 0 && !held && p.Opts.Preempt && p.preemptFor(st, &c) {
			return true
		}
		st.Explain(c.job, why, behind)
		if !p.Opts.Backfill && !p.Opts.SkipBlocked {
			p.rest, p.restBehind = sim.WhyOrder, c.job
			return false
		}
		if st.FreeGPUs == 0 {
			p.rest = sim.WhyGPUs
			return false
		}
		// A held job could start now, so it needs no place kept.
		if p.Opts.Backfill && reserved == nil && !held && st.Now-c.job.Submit >= p.Opts.ReserveAfter {
			reserved = c.job
			st.Explain(c.job, sim.WhyNext, nil)
		}
	}
	p.rest = sim.WhyLater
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
	// nodes is set for jobs of pods larger than one GPU, for which a count of
	// free GPUs says little: where the pods will go, and how many GPUs of
	// those nodes they leave.
	nodes map[int]int
}

type release struct {
	t float64
	g int
	r *sim.Running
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
			rels = append(rels, release{t: end, g: r.Job.GPUs, r: r})
		}
	}
	// Only the first few releases matter, so a heap beats sorting them all.
	heap.Init(&rels)
	if head.PodGPUs > 1 {
		return p.reserveNodes(st, head, rels)
	}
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

// reserveNodes finds the first moment at which the job's pods fit, by letting
// the running jobs end in order.
func (p *Policy) reserveNodes(st *sim.State, head *model.Job, rels releases) reservation {
	room := newRoom(st, head)
	var gone []*sim.Running
	for len(rels) > 0 {
		t := rels[0].t
		for len(rels) > 0 && rels[0].t == t {
			r := heap.Pop(&rels).(release).r
			room.move(r, 1)
			gone = append(gone, r)
		}
		if !room.fits() {
			continue
		}
		for _, r := range gone {
			st.Lend(r)
		}
		defer func() {
			for _, r := range gone {
				st.Return(r)
			}
		}()
		slots, ok := p.place(st, head)
		if !ok {
			break
		}
		res := reservation{at: t, ok: true, nodes: map[int]int{}}
		for _, s := range slots {
			if _, seen := res.nodes[s.Node]; !seen {
				res.nodes[s.Node] = st.Nodes[s.Node].FreeCount
			}
			res.nodes[s.Node]--
		}
		return res
	}
	return reservation{nodes: map[int]int{}}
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

// victim is a job that preemption may stop, and what that wastes in seconds
// per GPU.
type victim struct {
	*sim.Running
	cost float64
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
	// Know that it works before touching anything.
	var chosen []victim
	switch {
	case j.PodGPUs <= 1:
		chosen = p.enough(victims, need)
	case j.PodGPUs == j.GPUs:
		chosen = p.onOneNode(st, j, victims)
	default:
		chosen = p.untilItFits(st, j, victims)
	}
	if len(chosen) == 0 {
		return false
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

// spare tracks how far each team is above its quota while victims are picked.
type spare map[*sim.TeamState]float64

// take counts a victim against its team, unless that would push the team
// below its quota.
func (s spare) take(v victim) bool {
	left, ok := s[v.Team]
	if !ok {
		left = v.Team.Usage.GPU - float64(v.Team.Team.Quota)
	}
	if left < float64(v.Job.GPUs) {
		return false
	}
	s[v.Team] = left - float64(v.Job.GPUs)
	return true
}

// enough takes victims in order until they hold need GPUs, wherever those are.
func (p *Policy) enough(victims []victim, need int) []victim {
	over := spare{}
	gather := 0
	var chosen []victim
	for _, v := range victims {
		if gather >= need {
			break
		}
		if over.take(v) {
			chosen = append(chosen, v)
			gather += v.Job.GPUs
		}
	}
	if gather < need {
		return nil
	}
	if !p.Opts.CheapVictims {
		return chosen
	}
	// A large late pick can make earlier ones unnecessary.
	kept := chosen[:0]
	for _, v := range chosen {
		if gather-v.Job.GPUs >= need {
			gather -= v.Job.GPUs
			continue
		}
		kept = append(kept, v)
	}
	return kept
}

// onOneNode picks, for a job of one pod, the node that can be cleared at the
// lowest cost.
func (p *Policy) onOneNode(st *sim.State, j *model.Job, victims []victim) []victim {
	byNode := map[int][]victim{}
	for _, v := range victims {
		seen := map[int]bool{}
		for _, s := range v.Slots {
			if !seen[s.Node] {
				seen[s.Node] = true
				byNode[s.Node] = append(byNode[s.Node], v)
			}
		}
	}
	on := func(v victim, node int) (n int) {
		for _, s := range v.Slots {
			if s.Node == node {
				n++
			}
		}
		return n
	}
	var best []victim
	bestWaste := 0.0
	for node := range st.Nodes {
		if len(byNode[node]) == 0 || !st.NodeMatches(st.Nodes[node].Node, j) {
			continue
		}
		over := spare{}
		free := st.Nodes[node].FreeCount
		var chosen []victim
		for _, v := range byNode[node] {
			if free >= j.GPUs {
				break
			}
			if over.take(v) {
				chosen = append(chosen, v)
				free += on(v, node)
			}
		}
		if free < j.GPUs {
			continue
		}
		waste := 0.0
		kept := chosen[:0]
		for _, v := range chosen {
			if free-on(v, node) >= j.GPUs {
				free -= on(v, node)
				continue
			}
			kept = append(kept, v)
			waste += v.cost * float64(v.Job.GPUs)
		}
		if best == nil || waste < bestWaste {
			best, bestWaste = kept, waste
		}
	}
	return best
}

// untilItFits takes victims in order until the job's pods have room, then
// spares those it could do without. The pods fit when the nodes together have
// that many pod-sized pieces free.
func (p *Policy) untilItFits(st *sim.State, j *model.Job, victims []victim) []victim {
	r := newRoom(st, j)
	over := spare{}
	var chosen []victim
	for _, v := range victims {
		if r.fits() {
			break
		}
		if over.take(v) {
			r.move(v.Running, 1)
			chosen = append(chosen, v)
		}
	}
	if !r.fits() {
		return nil
	}
	kept := chosen[:0]
	for _, v := range chosen {
		if r.move(v.Running, -1); !r.fits() {
			r.move(v.Running, 1)
			kept = append(kept, v)
		}
	}
	return kept
}

// room counts the GPUs a job could use, in pieces of the size of its pods,
// while running jobs are thought away. The job fits when they are enough,
// which is far cheaper to keep track of than to look for a placement.
type room struct {
	st   *sim.State
	j    *model.Job
	free map[int]int // of the nodes touched so far
	gpus int
}

func newRoom(st *sim.State, j *model.Job) *room {
	r := &room{st: st, j: j, free: map[int]int{}}
	for i := range st.Nodes {
		if st.NodeMatches(st.Nodes[i].Node, j) {
			r.gpus += whole(&st.Nodes[i], j)
		}
	}
	return r
}

func (r *room) fits() bool { return r.gpus >= r.j.GPUs }

// move adds a running job's GPUs to the free ones (by 1) or takes them back
// (by -1).
func (r *room) move(v *sim.Running, by int) {
	per := max(1, r.j.PodGPUs)
	for _, s := range v.Slots {
		if !r.st.NodeMatches(r.st.Nodes[s.Node].Node, r.j) {
			continue
		}
		f, ok := r.free[s.Node]
		if !ok {
			f = r.st.Nodes[s.Node].FreeCount
		}
		r.gpus += (f+by)/per*per - f/per*per
		r.free[s.Node] = f + by
	}
}
