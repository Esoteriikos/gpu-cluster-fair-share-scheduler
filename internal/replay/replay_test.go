package replay

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

func record(t *testing.T, c *model.Cluster, jobs []*model.Job, names []string, edit func(*sim.Options)) *Data {
	t.Helper()
	var recs []*Recorder
	var ms []*sim.Metrics
	for _, name := range names {
		po, err := sched.Preset(name)
		if err != nil {
			t.Fatal(err)
		}
		cp := make([]*model.Job, len(jobs))
		for i, j := range jobs {
			c := *j
			cp[i] = &c
		}
		o := sim.DefaultOptions()
		if edit != nil {
			edit(&o)
		}
		r := NewRecorder(c, len(jobs))
		o.Observer = r
		m, err := sim.Run(c, &trace.Trace{Jobs: cp}, sched.New(po), o)
		if err != nil {
			t.Fatal(err)
		}
		recs, ms = append(recs, r), append(ms, m)
	}
	return New(c, jobs, names, recs, ms)
}

// One 4-GPU node, two GPUs each for a and b. Under quotas a2 waits for a1 to
// end at 600 s although b's GPUs are free; big waits for the whole node.
func TestReasonsAndHistory(t *testing.T) {
	c := model.UniformCluster("toy", 1, 4, "", 2, model.Defaults{})
	c.Teams = []model.Team{{Name: "a", Quota: 2, Weight: .5}, {Name: "b", Quota: 4, Weight: .5}}
	jobs := []*model.Job{
		{ID: "a1", Team: "a", GPUs: 2, Submit: 0, Duration: 600, Idle: []model.Span{{Start: 60, Len: 120}}},
		{ID: "a2", Team: "a", GPUs: 2, Submit: 0, Duration: 600},
		{ID: "big", Team: "b", GPUs: 4, Submit: 10, Duration: 600},
	}
	d := record(t, c, jobs, []string{"fifo", "drf-topo-backfill"}, nil)
	why := func(p int) map[int32]sim.Why {
		out := map[int32]sim.Why{}
		for _, e := range d.Policies[p].rec.events {
			if e.kind == evWhy && e.t <= 10 {
				out[e.job] = e.why
			}
		}
		return out
	}
	if got, want := why(0), map[int32]sim.Why{1: sim.WhyQuota, 2: sim.WhyGPUs}; !reflect.DeepEqual(got, want) {
		t.Errorf("reasons under quotas %v, want %v", got, want)
	}
	if got, want := why(1), map[int32]sim.Why{2: sim.WhyGPUs}; !reflect.DeepEqual(got, want) {
		t.Errorf("reasons with borrowing %v, want %v", got, want)
	}
	h := d.History(1)
	if got := h.Policies[0].Runs[0]; got.Start != 600 || got.End != 1200 || !reflect.DeepEqual(got.Nodes, []string{"n000"}) {
		t.Errorf("a2 under quotas ran %+v, want 600 to 1200 on n000", got)
	}
	if got := h.Policies[1].Runs[0].Start; got != 0 {
		t.Errorf("a2 with borrowing started at %v, want 0", got)
	}
	if got := d.Policies[0].rec.jobs[0].runs[0].Idle; !reflect.DeepEqual(got, []Span{{60, 180}}) {
		t.Errorf("idle stretches %v", got)
	}
	if got := d.Find("a", 5); !reflect.DeepEqual(got, []int{0, 1}) {
		t.Errorf("found %v", got)
	}
}

// view is the state a page builds from chunks.
type view struct {
	running map[int32]string
	queued  map[int32]string
	down    map[int32]bool
}

func open(c *Chunk) *view {
	v := &view{map[int32]string{}, map[int32]string{}, map[int32]bool{}}
	for _, r := range c.Running {
		v.running[r[0].(int32)] = fmt.Sprint(r[1:])
	}
	for _, q := range c.Queued {
		v.queued[q[0].(int32)] = fmt.Sprint(q[1:])
	}
	for _, n := range c.Down {
		v.down[n] = true
	}
	return v
}

func (v *view) apply(e []any) {
	switch id := e[2].(int32); e[1].(int) {
	case evQueued:
		v.queued[id] = fmt.Sprint([]any{sim.WhyNew, int32(-1)})
	case evWhy:
		v.queued[id] = fmt.Sprint(e[3:])
	case evStart:
		delete(v.queued, id)
		v.running[id] = fmt.Sprint([]any{e[0], e[3], e[4]})
	case evStop:
		delete(v.running, id)
	case evDown:
		v.down[id] = true
	case evUp:
		delete(v.down, id)
	}
}

// Playing a chunk to its end gives exactly the state the next one starts
// with, whatever happens in between, and every job is described where used.
func TestChunksJoin(t *testing.T) {
	o := trace.DefaultSynth()
	o.Jobs = 500
	tr := trace.Synthetic(o)
	for i, j := range tr.Jobs {
		if i%3 == 0 && j.Duration > 7200 {
			j.Idle = []model.Span{{Start: 600, Len: 5400}}
		}
	}
	c := model.UniformCluster("busy", 10, 8, "", 4, model.Defaults{})
	c.SetTeamsFromDemand(tr.Demand(), tr.Largest())
	d := record(t, c, tr.Jobs, sched.PresetNames(), func(o *sim.Options) {
		o.NodeMTBF, o.NodeRepair, o.CheckpointEvery = 100*3600, 4*3600, 3600
		o.Idle.Enabled, o.Idle.Reclaim = true, "backlog"
	})
	if d.Chunks() < 5 {
		t.Fatalf("only %d chunks", d.Chunks())
	}
	for p, pol := range d.Policies {
		kinds := map[int]int{}
		ended := map[sim.End]int{}
		v := open(d.Chunk(p, 0))
		for i := range d.Chunks() {
			c := d.Chunk(p, i)
			if want := open(c); !reflect.DeepEqual(v, want) {
				t.Fatalf("%s: chunk %d starts with another state than chunk %d ends with", pol.Name, i, i-1)
			}
			last := c.Start
			for _, e := range c.Events {
				at := e[0].(float64)
				if at < last || at >= c.End {
					t.Fatalf("%s: event at %v in chunk %v to %v after %v", pol.Name, at, c.Start, c.End, last)
				}
				last = at
				kinds[e[1].(int)]++
				if e[1].(int) == evStop {
					ended[e[3].(sim.End)]++
				}
				if k := e[1].(int); k <= evStop {
					if _, ok := c.Jobs[e[2].(int32)]; !ok {
						t.Fatalf("%s: job %v is not described", pol.Name, e[2])
					}
				}
				v.apply(e)
			}
			if _, err := json.Marshal(c); err != nil {
				t.Fatal(err)
			}
		}
		if len(v.running) != 0 || len(v.queued) != 0 {
			t.Errorf("%s: %d jobs run and %d wait at the end", pol.Name, len(v.running), len(v.queued))
		}
		m := pol.Metrics
		if ended[sim.EndPreempted] != m.Preemptions || ended[sim.EndFailed] != m.FailedRuns || ended[sim.EndReclaimed] != m.Reclaims {
			t.Errorf("%s: ends %v, metrics say %d preempted, %d failed, %d reclaimed", pol.Name, ended, m.Preemptions, m.FailedRuns, m.Reclaims)
		}
		if kinds[evDown] != m.NodeFailures || m.NodeFailures == 0 {
			t.Errorf("%s: %d failures recorded, %d in the metrics", pol.Name, kinds[evDown], m.NodeFailures)
		}
		if len(pol.Series.Used) != d.Points || pol.Series.Used[d.Points-1] != 0 {
			t.Errorf("%s: series has %d points and ends with %d GPUs", pol.Name, len(pol.Series.Used), pol.Series.Used[len(pol.Series.Used)-1])
		}
		// Waits in the recording are the waits in the results.
		var waits []float64
		for i, j := range d.Jobs {
			waits = append(waits, pol.rec.jobs[i].runs[0].Start-j.Submit)
		}
		sort.Float64s(waits)
		if got := sim.Percentile(waits, .95) / 60; got != m.WaitP95Min {
			t.Errorf("%s: p95 wait %v from the recording, %v in the metrics", pol.Name, got, m.WaitP95Min)
		}
	}
}

// Watching a run must not change it.
func TestObservingChangesNothing(t *testing.T) {
	o := trace.DefaultSynth()
	o.Jobs = 300
	tr := trace.Synthetic(o)
	c := model.UniformCluster("busy", 6, 8, "", 4, model.Defaults{})
	c.SetTeamsFromDemand(tr.Demand(), tr.Largest())
	for _, name := range sched.PresetNames() {
		var got []*sim.Metrics
		for _, watch := range []bool{false, true} {
			po, _ := sched.Preset(name)
			jobs := make([]*model.Job, len(tr.Jobs))
			for i, j := range tr.Jobs {
				cp := *j
				jobs[i] = &cp
			}
			so := sim.DefaultOptions()
			if watch {
				so.Observer = NewRecorder(c, len(jobs))
			}
			m, err := sim.Run(c, &trace.Trace{Jobs: jobs}, sched.New(po), so)
			if err != nil {
				t.Fatal(err)
			}
			m.Settings.Observer = nil
			got = append(got, m)
		}
		if !reflect.DeepEqual(got[0], got[1]) {
			t.Errorf("%s: metrics differ when the run is recorded", name)
		}
	}
}
