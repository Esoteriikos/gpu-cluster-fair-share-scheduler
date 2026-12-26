// Package replay records simulator runs and cuts them into pieces small enough
// to load one at a time, so that a page can show any moment of a long run.
package replay

import (
	"sort"
	"strings"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
)

// Kinds of event. In a chunk each event is a list that starts with its time
// and kind.
const (
	evQueued = iota // job
	evWhy           // job, reason, job it waits for or -1
	evStart         // job, GPUs, idle stretches
	evStop          // job, how it ended
	evDown          // node
	evUp            // node
)

type event struct {
	t         float64
	kind      int
	job, node int32
	run       int32 // index into the job's runs, for start and stop
	why       sim.Why
	behind    int32
}

// Span is a stretch of time.
type Span [2]float64

// Run is one stay of a job on its GPUs. End is zero while it is not known.
type Run struct {
	Start, End float64
	GPUs       []int32 // numbered over the whole cluster
	Idle       []Span  // when the trace recorded all of its GPUs as unused
	How        sim.End
}

type jobLog struct {
	queued []float64
	runs   []Run
}

// Recorder is a sim.Observer that keeps one run.
type Recorder struct {
	offset []int32 // first GPU of each node
	events []event
	jobs   []jobLog
}

// NewRecorder records a run of these jobs on this cluster.
func NewRecorder(c *model.Cluster, jobs int) *Recorder {
	r := &Recorder{jobs: make([]jobLog, jobs)}
	n := int32(0)
	for i := range c.Nodes {
		r.offset = append(r.offset, n)
		n += int32(c.Nodes[i].GPUs)
	}
	return r
}

func (r *Recorder) add(e event) { r.events = append(r.events, e) }

// Queued implements sim.Observer.
func (r *Recorder) Queued(now float64, j *model.Job) {
	r.jobs[j.Seq].queued = append(r.jobs[j.Seq].queued, now)
	r.add(event{t: now, kind: evQueued, job: int32(j.Seq)})
}

// Waiting implements sim.Observer.
func (r *Recorder) Waiting(now float64, j *model.Job, why sim.Why, behind *model.Job) {
	b := int32(-1)
	if behind != nil {
		b = int32(behind.Seq)
	}
	r.add(event{t: now, kind: evWhy, job: int32(j.Seq), why: why, behind: b})
}

// Started implements sim.Observer.
func (r *Recorder) Started(now float64, run *sim.Running) {
	j := run.Job
	gpus := make([]int32, len(run.Slots))
	for i, s := range run.Slots {
		gpus[i] = r.offset[s.Node] + int32(s.GPU)
	}
	rec := Run{Start: now, GPUs: gpus}
	for _, s := range j.Idle {
		if s.Start+s.Len > run.From {
			rec.Idle = append(rec.Idle, Span{run.WallTime(max(s.Start, run.From)), run.WallTime(min(s.Start+s.Len, j.Duration))})
		}
	}
	l := &r.jobs[j.Seq]
	l.runs = append(l.runs, rec)
	r.add(event{t: now, kind: evStart, job: int32(j.Seq), run: int32(len(l.runs) - 1)})
}

// Stopped implements sim.Observer.
func (r *Recorder) Stopped(now float64, run *sim.Running, how sim.End) {
	l := &r.jobs[run.Job.Seq]
	last := &l.runs[len(l.runs)-1]
	last.End, last.How = now, how
	for len(last.Idle) > 0 && last.Idle[len(last.Idle)-1][0] >= now {
		last.Idle = last.Idle[:len(last.Idle)-1]
	}
	r.add(event{t: now, kind: evStop, job: int32(run.Job.Seq), run: int32(len(l.runs) - 1)})
}

// Node implements sim.Observer.
func (r *Recorder) Node(now float64, node int, down bool) {
	kind := evUp
	if down {
		kind = evDown
	}
	r.add(event{t: now, kind: kind, node: int32(node)})
}

// Policy is one policy's run, ready to be served.
type Policy struct {
	Name    string
	Metrics *sim.Metrics

	rec    *Recorder
	starts []int // first event of each chunk
	snaps  []snapshot
	Series Series
}

// Series are values at evenly spaced times.
type Series struct {
	Used    []int `json:"used"`    // GPUs in use
	Waiting []int `json:"waiting"` // jobs in the queue
	OldestH []int `json:"oldest"`  // longest wait so far, in seconds
}

type queued struct {
	since  float64
	why    sim.Why
	behind int32
}

type snapshot struct {
	running []int32 // jobs; their latest run at that time is in runs
	runs    []int32
	queued  []int32
	state   []queued
	down    []int32
}

// Data is a recorded comparison: one trace on one cluster under some policies.
type Data struct {
	Cluster  *model.Cluster
	Jobs     []*model.Job
	Policies []*Policy
	From, To float64 // first submission, last thing that happens
	Step     float64 // seconds per chunk
	Points   int     // of a series
}

// Seconds per chunk and points per series.
const (
	chunkSeconds = 6 * 3600
	seriesPoints = 1200
)

// New cuts recorded runs into chunks. jobs are in the order of the trace.
func New(c *model.Cluster, jobs []*model.Job, names []string, recs []*Recorder, ms []*sim.Metrics) *Data {
	d := &Data{Cluster: c, Jobs: jobs, Step: chunkSeconds, Points: seriesPoints}
	if len(jobs) > 0 {
		d.From = jobs[0].Submit
	}
	d.To = d.From
	for _, r := range recs {
		if n := len(r.events); n > 0 {
			d.To = max(d.To, r.events[n-1].t)
		}
	}
	for i, r := range recs {
		p := &Policy{Name: names[i], Metrics: ms[i], rec: r}
		p.cut(d)
		d.Policies = append(d.Policies, p)
	}
	return d
}

// Chunks is how many there are.
func (d *Data) Chunks() int { return int((d.To-d.From)/d.Step) + 1 }

// cut walks through the run once and keeps the state at every chunk's start.
func (p *Policy) cut(d *Data) {
	running := map[int32]int32{}
	waiting := map[int32]queued{}
	down := map[int32]bool{}
	used := 0
	step := (d.To - d.From) / float64(d.Points-1)
	next := 0
	sample := func(until float64) {
		for next < d.Points && d.From+float64(next)*step < until {
			at := d.From + float64(next)*step
			oldest := 0.0
			for _, q := range waiting {
				oldest = max(oldest, at-q.since)
			}
			p.Series.Used = append(p.Series.Used, used)
			p.Series.Waiting = append(p.Series.Waiting, len(waiting))
			p.Series.OldestH = append(p.Series.OldestH, int(oldest))
			next++
		}
	}
	keep := func(event int) {
		s := snapshot{}
		for j := range running {
			s.running = append(s.running, j)
		}
		sort.Slice(s.running, func(a, b int) bool { return s.running[a] < s.running[b] })
		for _, j := range s.running {
			s.runs = append(s.runs, running[j])
		}
		for j := range waiting {
			s.queued = append(s.queued, j)
		}
		sort.Slice(s.queued, func(a, b int) bool { return s.queued[a] < s.queued[b] })
		for _, j := range s.queued {
			s.state = append(s.state, waiting[j])
		}
		for n := range down {
			s.down = append(s.down, n)
		}
		sort.Slice(s.down, func(a, b int) bool { return s.down[a] < s.down[b] })
		p.starts = append(p.starts, event)
		p.snaps = append(p.snaps, s)
	}
	for i, e := range p.rec.events {
		for len(p.starts) < d.Chunks() && e.t >= d.From+float64(len(p.starts))*d.Step {
			keep(i)
		}
		sample(e.t)
		switch e.kind {
		case evQueued:
			// The wait counts from the first submission, as in the results.
			waiting[e.job] = queued{since: d.Jobs[e.job].Submit, behind: -1}
		case evWhy:
			q := waiting[e.job]
			q.why, q.behind = e.why, e.behind
			waiting[e.job] = q
		case evStart:
			delete(waiting, e.job)
			running[e.job] = e.run
			used += len(p.rec.jobs[e.job].runs[e.run].GPUs)
		case evStop:
			delete(running, e.job)
			used -= len(p.rec.jobs[e.job].runs[e.run].GPUs)
		case evDown:
			down[e.node] = true
		case evUp:
			delete(down, e.node)
		}
	}
	for len(p.starts) < d.Chunks() {
		keep(len(p.rec.events))
	}
	sample(d.To + 1)
}

// JobInfo is what does not change about a job: id, team number, GPUs, submit
// time and duration.
type JobInfo [5]any

// Chunk is the state at its start and what happens until the next one.
type Chunk struct {
	Index   int               `json:"i"`
	Start   float64           `json:"t0"`
	End     float64           `json:"t1"`
	Jobs    map[int32]JobInfo `json:"jobs"`
	Running [][]any           `json:"running"` // job, start, GPUs, idle stretches
	Queued  [][]any           `json:"queued"`  // job, reason, job it waits for
	Down    []int32           `json:"down"`
	Events  [][]any           `json:"events"`
}

// Chunk returns part i of policy p's run.
func (d *Data) Chunk(p, i int) *Chunk {
	pol := d.Policies[p]
	c := &Chunk{Index: i, Start: d.From + float64(i)*d.Step, Jobs: map[int32]JobInfo{}, Running: [][]any{}, Queued: [][]any{}, Down: []int32{}, Events: [][]any{}}
	c.End = c.Start + d.Step
	teams := map[string]int{}
	for k, t := range d.Cluster.Teams {
		teams[t.Name] = k
	}
	know := func(jobs ...int32) {
		for _, j := range jobs {
			if _, ok := c.Jobs[j]; !ok && j >= 0 {
				m := d.Jobs[j]
				c.Jobs[j] = JobInfo{m.ID, teams[m.Team], m.GPUs, m.Submit, m.Duration}
			}
		}
	}
	idle := func(r *Run) []Span {
		if r.Idle == nil {
			return []Span{}
		}
		return r.Idle
	}
	s := pol.snaps[i]
	for k, j := range s.running {
		r := &pol.rec.jobs[j].runs[s.runs[k]]
		know(j)
		c.Running = append(c.Running, []any{j, r.Start, r.GPUs, idle(r)})
	}
	for k, j := range s.queued {
		know(j, s.state[k].behind)
		c.Queued = append(c.Queued, []any{j, s.state[k].why, s.state[k].behind})
	}
	c.Down = append(c.Down, s.down...)
	end := len(pol.rec.events)
	if i+1 < len(pol.starts) {
		end = pol.starts[i+1]
	}
	for _, e := range pol.rec.events[pol.starts[i]:end] {
		row := []any{e.t, e.kind}
		switch e.kind {
		case evQueued:
			know(e.job)
			row = append(row, e.job)
		case evWhy:
			know(e.job, e.behind)
			row = append(row, e.job, e.why, e.behind)
		case evStart:
			know(e.job)
			r := &pol.rec.jobs[e.job].runs[e.run]
			row = append(row, e.job, r.GPUs, idle(r))
		case evStop:
			know(e.job)
			row = append(row, e.job, pol.rec.jobs[e.job].runs[e.run].How)
		default:
			row = append(row, e.node)
		}
		c.Events = append(c.Events, row)
	}
	return c
}

// History is a job's life under every policy.
type History struct {
	Job      int32      `json:"job"`
	ID       string     `json:"id"`
	Team     string     `json:"team"`
	GPUs     int        `json:"gpus"`
	Submit   float64    `json:"submit"`
	Duration float64    `json:"duration"`
	Policies []JobStays `json:"policies"`
}

// JobStays lists when a job queued and where it ran under one policy.
type JobStays struct {
	Queued []float64 `json:"queued"`
	Runs   []Stay    `json:"runs"`
}

// Stay is one run of a job. End is -1 if it was still running.
type Stay struct {
	Start float64  `json:"start"`
	End   float64  `json:"end"`
	How   sim.End  `json:"how"`
	Nodes []string `json:"nodes"`
	Moved bool     `json:"moved"` // to other GPUs than the run before
}

// History returns job i, which must exist.
func (d *Data) History(i int) *History {
	m := d.Jobs[i]
	h := &History{Job: int32(i), ID: m.ID, Team: m.Team, GPUs: m.GPUs, Submit: m.Submit, Duration: m.Duration}
	for _, p := range d.Policies {
		l := p.rec.jobs[i]
		s := JobStays{Queued: append([]float64{}, l.queued...), Runs: []Stay{}}
		for k := range l.runs {
			r := &l.runs[k]
			stay := Stay{Start: r.Start, End: r.End, How: r.How}
			if r.End == 0 && r.Start > 0 || r.End < r.Start {
				stay.End = -1
			}
			for _, g := range r.GPUs {
				n := d.Cluster.Nodes[p.rec.node(g)].ID
				if len(stay.Nodes) == 0 || stay.Nodes[len(stay.Nodes)-1] != n {
					stay.Nodes = append(stay.Nodes, n)
				}
			}
			stay.Moved = k > 0 && !sameGPUs(l.runs[k-1].GPUs, r.GPUs)
			s.Runs = append(s.Runs, stay)
		}
		h.Policies = append(h.Policies, s)
	}
	return h
}

func (r *Recorder) node(gpu int32) int {
	return sort.Search(len(r.offset), func(i int) bool { return r.offset[i] > gpu }) - 1
}

func sameGPUs(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Find returns up to n jobs whose id contains the text, an exact match first.
func (d *Data) Find(text string, n int) []int {
	out := []int{}
	for i, j := range d.Jobs {
		if j.ID == text {
			out = append([]int{i}, out...)
		} else if len(out) < n && strings.Contains(j.ID, text) {
			out = append(out, i)
		}
	}
	return out[:min(n, len(out))]
}
