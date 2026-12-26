package trace

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// PAIReport says what the PAI converter kept and dropped.
type PAIReport struct {
	Jobs        int
	Tasks       int
	Kept        int
	NoGPU       int
	NoTasks     int
	BadTimes    int
	NotFinished int
	Teams       int
	Start       float64
}

// PAIOptions control the Alibaba PAI conversion.
type PAIOptions struct {
	// TopTeams keeps the N users with the most GPU demand as teams and
	// folds the rest into "other". Zero keeps every user.
	TopTeams int
	// FromDay and Days keep one part of the trace; zero Days keeps the rest.
	FromDay, Days float64
}

// ConvertPAI reads pai_job_table.csv and pai_task_table.csv from dir (the
// headers are in separate .header files in the published trace, so the CSVs
// have none). Each job becomes one
// gang job: GPUs is the ceiling of the summed fractional GPU plan over its
// tasks and instances, CPU and memory are summed the same way, the duration
// runs from the earliest task start to the latest task end, and the team is
// the user: the trace has no organisation, and its group tag marks repeats of
// the same job rather than people.
func ConvertPAI(dir string, opt PAIOptions) (*Trace, PAIReport, error) {
	var rep PAIReport
	// Job table: job_name -> (user, status, start).
	type jobRow struct {
		user, status string
		start        float64
	}
	jobs := map[string]jobRow{}
	jf, err := os.Open(filepath.Join(dir, "pai_job_table.csv"))
	if err != nil {
		return nil, rep, err
	}
	cr := newLooseCSV(jf)
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			jf.Close()
			return nil, rep, fmt.Errorf("job table: %w", err)
		}
		if len(rec) < 6 {
			continue
		}
		rep.Jobs++
		start, err := strconv.ParseFloat(rec[4], 64)
		if err != nil {
			rep.BadTimes++
			continue
		}
		jobs[strings.Clone(rec[0])] = jobRow{user: strings.Clone(rec[2]), status: strings.Clone(rec[3]), start: start}
	}
	jf.Close()

	// Task table, aggregated per job.
	type agg struct {
		gpu, cpu, mem   float64
		start, end      float64
		gpuType         string
		tasks, finished int
	}
	aggs := map[string]*agg{}
	tf, err := os.Open(filepath.Join(dir, "pai_task_table.csv"))
	if err != nil {
		return nil, rep, err
	}
	cr = newLooseCSV(tf)
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			tf.Close()
			return nil, rep, fmt.Errorf("task table: %w", err)
		}
		if len(rec) < 10 {
			continue
		}
		rep.Tasks++
		name := rec[0]
		a := aggs[name]
		if a == nil {
			a = &agg{start: math.Inf(1)}
			aggs[strings.Clone(name)] = a
		}
		a.tasks++
		inst := pf(rec[2])
		if inst <= 0 {
			inst = 1
		}
		a.gpu += inst * pf(rec[8]) / 100
		a.cpu += inst * pf(rec[6]) / 100
		a.mem += inst * pf(rec[7])
		if rec[9] != "" && a.gpuType == "" && pf(rec[8]) > 0 {
			a.gpuType = strings.Clone(rec[9])
		}
		st, err1 := strconv.ParseFloat(rec[4], 64)
		en, err2 := strconv.ParseFloat(rec[5], 64)
		if err1 == nil && err2 == nil && en > st {
			a.finished++
			if st < a.start {
				a.start = st
			}
			if en > a.end {
				a.end = en
			}
		}
	}
	tf.Close()

	t := &Trace{Source: "alibaba-pai-2020"}
	for name, jr := range jobs {
		a := aggs[name]
		if a == nil {
			rep.NoTasks++
			continue
		}
		if a.gpu <= 0 {
			rep.NoGPU++
			continue
		}
		if a.finished == 0 || math.IsInf(a.start, 1) || a.end <= a.start {
			rep.NotFinished++
			continue
		}
		j := &model.Job{
			ID: name, Team: jr.user, User: jr.user,
			GPUs:     int(math.Ceil(a.gpu - 1e-9)),
			GPUType:  a.gpuType,
			CPU:      math.Round(a.cpu*100) / 100,
			MemGB:    math.Round(a.mem*100) / 100,
			Submit:   jr.start,
			Duration: a.end - a.start,
			Status:   jr.status,
			Gang:     true,
		}
		if w := a.start - jr.start; w > 0 {
			j.TraceWait = w
		}
		t.Jobs = append(t.Jobs, j)
	}
	if len(t.Jobs) == 0 {
		return nil, rep, fmt.Errorf("no usable GPU jobs in %s", dir)
	}
	t.Sort()
	rep.Start = t.Jobs[0].Submit
	for _, j := range t.Jobs {
		j.Submit -= rep.Start
		j.Estimate = j.Duration
	}
	if opt.FromDay > 0 || opt.Days > 0 {
		to := 0.0
		if opt.Days > 0 {
			to = (opt.FromDay + opt.Days) * 86400
		}
		t = t.Window(opt.FromDay*86400, to, true)
	}
	if opt.TopTeams > 0 {
		foldTeams(t, opt.TopTeams)
	}
	teams := map[string]bool{}
	for _, j := range t.Jobs {
		teams[j.Team] = true
	}
	// The published names are long random strings; a short index is enough and
	// keeps the shipped file small.
	for i, j := range t.Jobs {
		j.ID = "pai-" + strconv.Itoa(i)
	}
	rep.Teams = len(teams)
	rep.Kept = len(t.Jobs)
	return t, rep, nil
}

// foldTeams keeps the n teams with the most GPU demand and renames the rest
// to "other".
func foldTeams(t *Trace, n int) {
	d := t.Demand()
	names := make([]string, 0, len(d))
	for k := range d {
		names = append(names, k)
	}
	sort.Slice(names, func(a, b int) bool {
		if d[names[a]] != d[names[b]] {
			return d[names[a]] > d[names[b]]
		}
		return names[a] < names[b]
	})
	keep := map[string]bool{}
	for i, k := range names {
		if i >= n {
			break
		}
		keep[k] = true
	}
	for _, j := range t.Jobs {
		if !keep[j.Team] {
			j.Team = "other"
		}
	}
}

// PAICluster builds a cluster from pai_machine_spec.csv
// (machine,gpu_type,cap_cpu,cap_mem,cap_gpu), skipping CPU-only machines.
// Racks are groups of rackSize machines of the same GPU type in file order.
func PAICluster(dir string, rackSize int) (*model.Cluster, error) {
	f, err := os.Open(filepath.Join(dir, "pai_machine_spec.csv"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	c := &model.Cluster{Name: "alibaba-pai-2020", Source: "alibaba/clusterdata cluster-trace-gpu-v2020 pai_machine_spec", Defaults: model.Defaults{CPUPerGPU: 8, MemGBPerGPU: 48}}
	cr := newLooseCSV(f)
	perType := map[string]int{}
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(rec) < 5 {
			continue
		}
		g := int(pf(rec[4]))
		if g <= 0 {
			continue
		}
		gt := rec[1]
		n := model.Node{
			ID: rec[0], GPUs: g, GPUType: gt,
			CPUs: pf(rec[2]), MemGB: pf(rec[3]),
			Rack:   fmt.Sprintf("%s-r%02d", strings.ToLower(gt), perType[gt]/rackSize),
			NVLink: model.DefaultNVLink(g),
		}
		perType[gt]++
		c.Nodes = append(c.Nodes, n)
	}
	if len(c.Nodes) == 0 {
		return nil, fmt.Errorf("machine spec has no GPU machines")
	}
	return c, nil
}

func newLooseCSV(r io.Reader) *csv.Reader {
	cr := csv.NewReader(bufio.NewReaderSize(r, 1<<20))
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true
	cr.LazyQuotes = true
	return cr
}

func pf(s string) float64 {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0
	}
	return v
}
