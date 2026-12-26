package trace

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

func TestCompactRoundTrip(t *testing.T) {
	in := &Trace{Jobs: []*model.Job{{
		ID: "j1", Team: "a", User: "u", Submit: 5, GPUs: 4, Duration: 3600, Estimate: 3600, GPUType: "V100", CPU: 1.5, MemGB: 8,
		Priority: 1, Status: "Pass", TraceNodes: 2, TraceWait: 9, Gang: true,
		Idle: []model.Span{{Start: 60, Len: 900}, {Start: 1800, Len: 1200}},
	}}}
	var buf bytes.Buffer
	if err := in.Write(&buf); err != nil {
		t.Fatal(err)
	}
	out, err := Read(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in.Jobs[0], out.Jobs[0]) {
		t.Fatalf("round trip changed the job:\n%+v\n%+v", in.Jobs[0], out.Jobs[0])
	}
}

func TestReadRejectsBadRows(t *testing.T) {
	head := "id,team,submit_s,gpus,duration_s,idle\n"
	for name, row := range map[string]string{
		"no gpus": "j,a,0,0,10,", "not a number": "j,a,x,1,10,", "overlapping idle": "j,a,0,1,100,0:50;20:10", "bad idle": "j,a,0,1,100,5",
	} {
		if _, err := Read(strings.NewReader(head + row + "\n")); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Read(strings.NewReader("id,team\n")); err == nil {
		t.Error("missing columns accepted")
	}
}

const phillyLog = `[
{"status":"Pass","vc":"v1","jobid":"late","user":"u","submitted_time":"2017-10-03 01:00:00","attempts":[
  {"start_time":"2017-10-03 01:10:00","end_time":"2017-10-03 01:20:00","detail":[{"ip":"m1","gpus":["gpu0","gpu1"]}]},
  {"start_time":"2017-10-03 01:30:00","end_time":"2017-10-03 02:00:00","detail":[{"ip":"m1","gpus":["gpu1"]},{"ip":"m2","gpus":["gpu0"]}]}]},
{"status":"Killed","vc":"v2","jobid":"early","user":"u","submitted_time":"2017-10-03 00:30:00","attempts":[
  {"start_time":"2017-10-03 00:30:00","end_time":"2017-10-03 00:50:00","detail":[{"ip":"m1","gpus":["gpu0"]}]}]},
{"status":"Pass","vc":"v1","jobid":"none","user":"u","submitted_time":"2017-10-03 00:40:00","attempts":[]},
{"status":"Pass","vc":"v1","jobid":"open","user":"u","submitted_time":"2017-10-03 00:40:00","attempts":[
  {"start_time":"2017-10-03 00:50:00","end_time":null,"detail":[{"ip":"m1","gpus":["gpu0"]}]}]}
]`

func TestConvertPhilly(t *testing.T) {
	tr, rep, err := ConvertPhilly(strings.NewReader(phillyLog))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Kept != 2 || rep.NoAttempts != 1 || rep.StillRunning != 1 {
		t.Fatalf("report %+v", rep)
	}
	e, l := tr.Jobs[0], tr.Jobs[1]
	if e.ID != "early" || e.Submit != 0 || e.Duration != 1200 || e.GPUs != 1 {
		t.Errorf("early = %+v", e)
	}
	// Two attempts of 10 and 30 minutes; the gap between them is not run time.
	if l.Submit != 1800 || l.Duration != 2400 || l.GPUs != 2 || l.TraceNodes != 2 || l.TraceWait != 600 {
		t.Errorf("late = %+v", l)
	}
}

// Job "late" runs 01:10-01:20 and 01:30-02:00, which are minutes 0-9 and
// 10-39 of its run. Its GPUs are idle from 01:30 to 01:50 except that m2
// gpu0 is busy at 01:40, so there is one idle stretch before it and one after.
func TestAddPhillyIdle(t *testing.T) {
	tr, rep, err := ConvertPhilly(strings.NewReader(phillyLog))
	if err != nil {
		t.Fatal(err)
	}
	var util strings.Builder
	util.WriteString("time,machineId,gpu0_util,gpu1_util\n")
	row := func(h, m int, id, g0, g1 string) {
		util.WriteString("2017-10-03 " + two(h) + ":" + two(m) + ":00 PDT," + id + "," + g0 + "," + g1 + ",\n")
	}
	for m := 0; m < 180; m++ {
		g1 := "90.5"
		if m >= 90 && m < 110 {
			g1 = "0.0"
		}
		row(m/60, m%60, "m1", "NA", g1) // gpu0 has no data: job "early" must get no idle stretch
	}
	for m := 0; m < 180; m++ {
		g0 := "2.0"
		if m == 100 {
			g0 = "50"
		}
		row(m/60, m%60, "m2", g0, "0.0")
	}
	u, err := AddPhillyIdle(tr, rep.Holds(), strings.NewReader(util.String()), 5, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(tr.Jobs[0].Idle) != 0 {
		t.Errorf("early has no samples but got %v", tr.Jobs[0].Idle)
	}
	want := []model.Span{{Start: 600, Len: 600}, {Start: 1260, Len: 540}}
	if !reflect.DeepEqual(tr.Jobs[1].Idle, want) {
		t.Errorf("late idle = %v, want %v", tr.Jobs[1].Idle, want)
	}
	if u.Rows != 360 || u.JobsWithIdle != 1 || u.Spans != 2 {
		t.Errorf("report %+v", u)
	}
}

func two(n int) string { return string(rune('0'+n/10)) + string(rune('0'+n%10)) }

func TestConvertPAI(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("pai_job_table.csv", "j1,i1,alice,Terminated,100.0,900.0\nj2,i2,bob,Terminated,50.0,60.0\nj3,i3,bob,Running,70.0,\n")
	write("pai_task_table.csv", ""+
		"j1,ps,1.0,Terminated,110.0,900.0,600.0,10.0,,\n"+
		"j1,worker,3.0,Terminated,120.0,880.0,400.0,20.0,50.0,T4\n"+
		"j2,tensorflow,1.0,Terminated,55.0,60.0,100.0,1.0,,\n"+
		"j3,worker,1.0,Running,80.0,,100.0,1.0,100.0,V100\n")
	write("pai_machine_spec.csv", "m0,CPU,96,512,0\nm1,T4,96,512,2\nm2,V100,96,512,8\n")
	tr, rep, err := ConvertPAI(dir, PAIOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Kept != 1 || rep.NoGPU != 1 || rep.NotFinished != 1 {
		t.Fatalf("report %+v", rep)
	}
	j := tr.Jobs[0]
	// Three workers at half a GPU each need two whole GPUs; the job holds them
	// from its first task's start to its last task's end.
	if j.GPUs != 2 || j.CPU != 18 || j.MemGB != 70 || j.Duration != 790 || j.TraceWait != 10 || j.GPUType != "T4" || j.Team != "alice" {
		t.Errorf("job = %+v", j)
	}
	c, err := PAICluster(dir, 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Nodes) != 2 || c.TotalGPUs() != 10 {
		t.Errorf("cluster has %d nodes, %d GPUs, want 2 and 10", len(c.Nodes), c.TotalGPUs())
	}
}

func TestRepeat(t *testing.T) {
	tr := &Trace{Jobs: []*model.Job{{ID: "a", Submit: 0, GPUs: 1, Duration: 10}, {ID: "b", Submit: 100, GPUs: 2, Duration: 10}}}
	got := tr.Repeat(2, 30)
	var ids []string
	for _, j := range got.Jobs {
		ids = append(ids, j.ID)
	}
	if want := "a.0 a.1 b.0 b.1"; strings.Join(ids, " ") != want {
		t.Errorf("jobs %v, want %s", ids, want)
	}
	if got.Jobs[1].Submit != 30 || tr.Jobs[0].ID != "a" {
		t.Errorf("second copy at %v, original now %q", got.Jobs[1].Submit, tr.Jobs[0].ID)
	}
	c := (&model.Cluster{Nodes: []model.Node{{ID: "n", GPUs: 8, Rack: "r"}}}).Repeat(3)
	if c.TotalGPUs() != 24 || c.Nodes[2].ID != "n.2" || c.Nodes[2].Rack != "r.2" {
		t.Errorf("cluster %+v", c.Nodes)
	}
}
