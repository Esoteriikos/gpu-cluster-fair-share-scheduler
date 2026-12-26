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
	// When weights are quota shares, a weighted share of 1.0 is a team
	// holding exactly its quota, so 0.02 per hour means a day of waiting
	// makes up for holding half a quota more than another team.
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

// order returns the head job, and with backfill up to Window jobs, in
// policy order, leaving out teams whose quota blocks their next job. Within a team the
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
	window := 1
	if p.Opts.Backfill {
		window = p.Opts.Window
	}
	for len(out) < window {
		best := -1
		bestScore := 0.0
		for i, ts := range st.TeamList {
			if idx[i] >= len(ts.Queue) {
				continue
			}
			j := ts.Queue[idx[i]]
			if p.quotaBlocked(ts, j) {
				// Submission order holds inside a team, so its later jobs
				// wait too. Other teams are not affected.
				idx[i] = len(ts.Queue)
				continue
			}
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

// Round implements sim.Scheduler. Each pass starts at most one job, then
// ranks again, because starting a job changes its team's share.
func (p *Policy) Round(st *sim.State) {
	for p.pass(st) {
	}
}

func (p *Policy) pass(st *sim.State) bool {
	cands := p.order(st)
	if len(cands) == 0 {
		return false
	}
	head := &cands[0]
	if slots, ok := p.place(st, head.job); ok {
		st.Start(head.job, slots)
		return true
	}
	if p.Opts.Preempt && p.preemptFor(st, head) {
		return true
	}
	if len(cands) == 1 || st.FreeGPUs == 0 {
		return false
	}
	res := p.reservation(st, head.job)
	for i := range cands[1:] {
		c := &cands[i+1]
		if !p.backfillOK(st, res, head.job, c.job) {
			continue
		}
		if slots, ok := p.place(st, c.job); ok {
			st.Start(c.job, slots)
			return true
		}
	}
	return false
}

// reservation is the earliest time the blocked head job is expected to have
// enough GPUs, and how many will be free then.
type reservation struct {
	at   float64
	free int
	ok   bool
}

func (p *Policy) reservation(st *sim.State, head *model.Job) reservation {
	free := st.FreeFor(head)
	type release struct {
		t float64
		g int
	}
	rels := make([]release, 0, len(st.Running))
	for _, r := range st.Running {
		if !usable(st, r, head) {
			continue
		}
		// A job past its estimate could end at any moment.
		rels = append(rels, release{t: max(st.Now, r.EstimatedEnd()), g: r.Job.GPUs})
	}
	sort.Slice(rels, func(a, b int) bool { return rels[a].t < rels[b].t })
	for i, r := range rels {
		free += r.g
		if free < head.GPUs {
			continue
		}
		// Count everything released at the same moment.
		for _, more := range rels[i+1:] {
			if more.t > r.t {
				break
			}
			free += more.g
		}
		return reservation{at: r.t, free: free, ok: true}
	}
	return reservation{}
}

// usable says whether a running job's GPUs are of a type job j can use.
func usable(st *sim.State, r *sim.Running, j *model.Job) bool {
	return j.GPUType == "" || st.Cluster.Nodes[r.Slots[0].Node].GPUType == j.GPUType
}

// backfillOK is the EASY rule: a job may pass the blocked head if it should
// finish before the head's reservation, or if the head still has enough
// GPUs at that time with this job running.
func (p *Policy) backfillOK(st *sim.State, res reservation, head, j *model.Job) bool {
	if st.FreeFor(j) < j.GPUs {
		return false
	}
	if head.GPUType != "" && j.GPUType != "" && head.GPUType != j.GPUType {
		return true // they never compete for the same GPUs
	}
	if !res.ok {
		return false
	}
	return st.Now+j.Estimate <= res.at || res.free-j.GPUs >= head.GPUs
}

// preemptFor tries to free GPUs for a head job whose team is below quota by
// preempting jobs of teams above their quota. Victims are taken lowest
// priority first, then youngest, never taking a team below its quota, never in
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
		if !usable(st, r, j) {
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
	slots, ok := p.place(st, j)
	if ok {
		st.Start(j, slots)
	}
	return ok
}
