// Package sched implements the scheduling policies compared in this project.
// One Policy type is configured by Options; the named presets in Presets
// are the five schedulers PLAN.md describes.
package sched

import (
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
	// Topology scores placements by node, NVLink domain and rack locality;
	// off means first fit.
	Topology bool `json:"topology"`
	// Backfill lets jobs behind a blocked head start when they finish
	// before the head's reservation or leave it enough GPUs.
	Backfill bool `json:"backfill"`
	// Preempt lets a team below its quota take GPUs from teams above theirs.
	Preempt bool `json:"preempt"`

	// AgingPerHour lowers a job's DRF score by this much per hour waited.
	// Shares are in units of the cluster (1.0 = whole cluster per unit of
	// weight), so 0.02 per hour means a day of waiting equals half a
	// cluster of share.
	AgingPerHour float64 `json:"aging_per_hour"`
	// PriorityBoost lowers the score by this much per priority level.
	PriorityBoost float64 `json:"priority_boost"`
	// Window is how many queued jobs a round looks at for backfill.
	Window int `json:"window"`
	// MinRuntime protects a job from preemption for its first seconds of
	// running; MaxPreemptions caps how often one job can be preempted.
	MinRuntime     float64 `json:"min_runtime_s"`
	MaxPreemptions int     `json:"max_preemptions"`
}

// Presets are the schedulers compared in PLAN.md.
var Presets = []Options{
	{Name: "fifo", Order: "fifo", HardQuota: true},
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
	if o.AgingPerHour == 0 {
		o.AgingPerHour = 0.02
	}
	if o.PriorityBoost == 0 {
		o.PriorityBoost = 0.5
	}
	if o.Window == 0 {
		o.Window = 64
	}
	if o.MinRuntime == 0 {
		o.MinRuntime = 600
	}
	if o.MaxPreemptions == 0 {
		o.MaxPreemptions = 2
	}
	return o
}

// Policy is a Scheduler built from Options.
type Policy struct {
	Opts Options
}

// New builds a policy.
func New(o Options) *Policy { return &Policy{Opts: withDefaults(o)} }

// Name implements sim.Scheduler.
func (p *Policy) Name() string { return p.Opts.Name }

type candidate struct {
	job   *model.Job
	team  *sim.TeamState
	score float64
}

// order returns up to Window candidates in policy order. Within a team the
// queue is already priority-then-submit ordered; across teams FIFO merges
// by submit time and DRF picks the lowest weighted dominant share, less
// aging and priority boosts.
func (p *Policy) order(st *sim.State) []candidate {
	idx := make([]int, len(st.TeamList))
	shares := make([]float64, len(st.TeamList))
	for i, ts := range st.TeamList {
		shares[i] = ts.Share(st.Cap)
	}
	var out []candidate
	for len(out) < p.Opts.Window {
		best := -1
		bestScore := 0.0
		for i, ts := range st.TeamList {
			if idx[i] >= len(ts.Queue) {
				continue
			}
			j := ts.Queue[idx[i]]
			var s float64
			if p.Opts.Order == "fifo" {
				s = j.Submit
			} else {
				wait := (st.Now - j.Submit) / 3600
				s = shares[i] - p.Opts.AgingPerHour*wait - p.Opts.PriorityBoost*float64(j.Priority)
			}
			if best < 0 || s < bestScore || (s == bestScore && j.Submit < st.TeamList[best].Queue[idx[best]].Submit) {
				best = i
				bestScore = s
			}
		}
		if best < 0 {
			break
		}
		ts := st.TeamList[best]
		out = append(out, candidate{job: ts.Queue[idx[best]], team: ts, score: bestScore})
		idx[best]++
	}
	return out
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

// Round implements sim.Scheduler.
func (p *Policy) Round(st *sim.State) {
	for guard := 0; guard < 100000; guard++ {
		cands := p.order(st)
		if len(cands) == 0 {
			return
		}
		started := false
		var head *candidate
		for i := range cands {
			c := &cands[i]
			if p.quotaBlocked(c.team, c.job) {
				continue
			}
			if head == nil {
				if slots, ok := p.place(st, c.job); ok {
					st.Start(c.job, slots)
					started = true
					break
				}
				if st.FreeFor(c.job) >= c.job.GPUs {
					st.BlockedByFragmentation = true
				}
				head = c
				if !p.Opts.Backfill {
					break
				}
				continue
			}
			// Behind a blocked head: only with backfill.
			if p.backfillOK(st, head.job, c.job) {
				if slots, ok := p.place(st, c.job); ok {
					st.Start(c.job, slots)
					started = true
					break
				}
			}
		}
		if started {
			continue
		}
		if head != nil && p.Opts.Preempt && p.preemptFor(st, head) {
			continue
		}
		return
	}
}

// reservation computes when the head job could start if nothing new were
// placed: the earliest estimated time enough GPUs of its type are free, and
// how many will be free then.
func (p *Policy) reservation(st *sim.State, head *model.Job) (at float64, freeThen int, ok bool) {
	free := st.FreeFor(head)
	if free >= head.GPUs {
		return st.Now, free, true
	}
	type rel struct {
		t float64
		g int
	}
	var rels []rel
	for _, r := range st.Running {
		if head.GPUType != "" && r.Job.GPUType != head.GPUType {
			// Different type: its GPUs are useless to the head unless the
			// node types match; approximate by node type of the first slot.
			if st.Cluster.Nodes[r.Slots[0].Node].GPUType != head.GPUType {
				continue
			}
		}
		rels = append(rels, rel{t: r.Start + estimateFor(r), g: r.Job.GPUs})
	}
	sort.Slice(rels, func(a, b int) bool { return rels[a].t < rels[b].t })
	for _, r := range rels {
		free += r.g
		if free >= head.GPUs {
			return r.t, free, true
		}
	}
	return 0, 0, false
}

func estimateFor(r *sim.Running) float64 {
	// Scale the estimate to the remaining work for restarted jobs.
	if r.Job.Duration > 0 && r.Remaining != r.Job.Duration {
		return r.Job.Estimate * r.Remaining / r.Job.Duration
	}
	return r.Job.Estimate
}

// backfillOK is the EASY rule: a job may jump the blocked head if it is
// expected to finish before the head's reservation, or if enough GPUs
// would still be free at that time after it has taken its own.
func (p *Policy) backfillOK(st *sim.State, head, j *model.Job) bool {
	if st.FreeFor(j) < j.GPUs {
		return false
	}
	at, freeThen, ok := p.reservation(st, head)
	if !ok {
		return true // the head can never run; do not let it block anyone
	}
	if st.Now+j.Estimate <= at {
		return true
	}
	return freeThen-j.GPUs >= head.GPUs
}

// preemptFor tries to free GPUs for a head job whose team is below quota by
// preempting jobs of teams above their quota. Victims are taken lowest
// priority first, then youngest, never below their team's quota, never in
// their first MinRuntime seconds, never past MaxPreemptions. Returns true
// if the head job was started.
func (p *Policy) preemptFor(st *sim.State, head *candidate) bool {
	j := head.job
	ts := head.team
	if ts.Usage.GPU+float64(j.GPUs) > float64(ts.Team.Quota) {
		return false // the team would exceed its guarantee; no claim
	}
	var victims []*sim.Running
	for _, r := range st.Running {
		vt := st.TeamOf(r.Job)
		if vt == ts || !vt.OverQuota() {
			continue
		}
		if st.Now-r.Start < p.Opts.MinRuntime || r.Job.Preemptions() >= p.Opts.MaxPreemptions {
			continue
		}
		if j.GPUType != "" && st.Cluster.Nodes[r.Slots[0].Node].GPUType != j.GPUType {
			continue
		}
		victims = append(victims, r)
	}
	if len(victims) == 0 {
		return false
	}
	sort.Slice(victims, func(a, b int) bool {
		if victims[a].Job.Priority != victims[b].Job.Priority {
			return victims[a].Job.Priority < victims[b].Job.Priority
		}
		if victims[a].Start != victims[b].Start {
			return victims[a].Start > victims[b].Start
		}
		return victims[a].Job.ID < victims[b].Job.ID
	})
	// Check we can gather enough before touching anything.
	need := j.GPUs - st.FreeFor(j)
	gather := 0
	over := map[string]float64{}
	var chosen []*sim.Running
	for _, r := range victims {
		vt := st.TeamOf(r.Job)
		if _, ok := over[vt.Team.Name]; !ok {
			over[vt.Team.Name] = vt.Usage.GPU - float64(vt.Team.Quota)
		}
		if over[vt.Team.Name]-float64(r.Job.GPUs) < 0 {
			continue // would push the victim's team below its guarantee
		}
		over[vt.Team.Name] -= float64(r.Job.GPUs)
		chosen = append(chosen, r)
		gather += r.Job.GPUs
		if gather >= need {
			break
		}
	}
	if gather < need {
		return false
	}
	for _, r := range chosen {
		st.Preempt(r)
	}
	if slots, ok := p.place(st, j); ok {
		st.Start(j, slots)
		return true
	}
	// Placement still failed (type or topology); the freed GPUs go to the
	// next round rather than being wasted.
	return true
}
