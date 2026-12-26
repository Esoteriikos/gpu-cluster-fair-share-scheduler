// Package trace reads and writes job traces in one compact CSV format and
// converts the public Philly and Alibaba PAI traces into it.
//
// Compact format (header row required, .gz suffix means gzip):
//
//	id,team,user,submit_s,gpus,duration_s,gpu_type,cpu,mem_gb,priority,status,trace_nodes,trace_wait_s,idle
//
// submit_s is seconds since the trace start. duration_s is the time the job
// held its GPUs in the original trace. trace_nodes and trace_wait_s record
// what the original scheduler did, for comparison; they are not inputs to
// the simulated schedulers. idle lists recorded idle stretches as
// start:length pairs in seconds from the job's start, separated by ";".
package trace

import (
	"compress/gzip"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// Header is the compact CSV header.
var Header = []string{"id", "team", "user", "submit_s", "gpus", "duration_s", "gpu_type", "cpu", "mem_gb", "priority", "status", "trace_nodes", "trace_wait_s", "idle"}

// Trace is a list of jobs sorted by submit time plus where they came from.
type Trace struct {
	Jobs   []*model.Job
	Source string
}

// Open reads a compact trace file, gzip-decoding when the name ends in .gz.
func Open(path string) (*Trace, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var r io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		defer gz.Close()
		r = gz
	}
	t, err := Read(r)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	t.Source = path
	return t, nil
}

// Read parses the compact CSV format.
func Read(r io.Reader) (*Trace, error) {
	cr := csv.NewReader(r)
	cr.ReuseRecord = true
	head, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}
	col := map[string]int{}
	for i, h := range head {
		col[strings.TrimSpace(h)] = i
	}
	for _, need := range []string{"id", "team", "submit_s", "gpus", "duration_s"} {
		if _, ok := col[need]; !ok {
			return nil, fmt.Errorf("missing column %q", need)
		}
	}
	get := func(rec []string, name string) string {
		i, ok := col[name]
		if !ok || i >= len(rec) {
			return ""
		}
		return rec[i]
	}
	num := func(rec []string, name string) (float64, error) {
		s := get(rec, name)
		if s == "" {
			return 0, nil
		}
		return strconv.ParseFloat(s, 64)
	}
	t := &Trace{}
	line := 1
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		line++
		j := &model.Job{ID: get(rec, "id"), Team: get(rec, "team"), User: get(rec, "user"), GPUType: get(rec, "gpu_type"), Status: get(rec, "status"), Gang: true}
		var fail error
		set := func(dst *float64, name string) {
			if fail != nil {
				return
			}
			v, err := num(rec, name)
			if err != nil {
				fail = fmt.Errorf("line %d column %s: %w", line, name, err)
			}
			*dst = v
		}
		var gpus, prio, nodes float64
		set(&j.Submit, "submit_s")
		set(&gpus, "gpus")
		set(&j.Duration, "duration_s")
		set(&j.CPU, "cpu")
		set(&j.MemGB, "mem_gb")
		set(&prio, "priority")
		set(&nodes, "trace_nodes")
		set(&j.TraceWait, "trace_wait_s")
		if fail != nil {
			return nil, fail
		}
		if j.Idle, err = parseSpans(get(rec, "idle")); err != nil {
			return nil, fmt.Errorf("line %d column idle: %w", line, err)
		}
		j.GPUs = int(gpus)
		j.Priority = int(prio)
		j.TraceNodes = int(nodes)
		j.Estimate = j.Duration
		if j.GPUs <= 0 || j.Duration <= 0 {
			return nil, fmt.Errorf("line %d: job %s has gpus=%d duration=%v", line, j.ID, j.GPUs, j.Duration)
		}
		t.Jobs = append(t.Jobs, j)
	}
	t.Sort()
	return t, nil
}

// Sort orders jobs by submit time, then id, so runs are deterministic.
func (t *Trace) Sort() {
	sort.SliceStable(t.Jobs, func(a, b int) bool {
		if t.Jobs[a].Submit != t.Jobs[b].Submit {
			return t.Jobs[a].Submit < t.Jobs[b].Submit
		}
		return t.Jobs[a].ID < t.Jobs[b].ID
	})
}

// Save writes the compact format, gzip-encoding when the name ends in .gz.
func (t *Trace) Save(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var w io.Writer = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewWriterLevel(f, gzip.BestCompression)
		if err != nil {
			return err
		}
		defer gz.Close()
		w = gz
	}
	return t.Write(w)
}

// Write emits the compact CSV.
func (t *Trace) Write(w io.Writer) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(Header); err != nil {
		return err
	}
	for _, j := range t.Jobs {
		rec := []string{
			j.ID, j.Team, j.User,
			ftoa(j.Submit), strconv.Itoa(j.GPUs), ftoa(j.Duration),
			j.GPUType, ftoa(j.CPU), ftoa(j.MemGB), strconv.Itoa(j.Priority),
			j.Status, strconv.Itoa(j.TraceNodes), ftoa(j.TraceWait), formatSpans(j.Idle),
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

func parseSpans(s string) ([]model.Span, error) {
	if s == "" {
		return nil, nil
	}
	var out []model.Span
	for _, part := range strings.Split(s, ";") {
		a, b, ok := strings.Cut(part, ":")
		start, err1 := strconv.ParseFloat(a, 64)
		length, err2 := strconv.ParseFloat(b, 64)
		if !ok || err1 != nil || err2 != nil || length <= 0 {
			return nil, fmt.Errorf("bad span %q", part)
		}
		if n := len(out); n > 0 && start < out[n-1].Start+out[n-1].Len {
			return nil, fmt.Errorf("span %q overlaps the one before", part)
		}
		out = append(out, model.Span{Start: start, Len: length})
	}
	return out, nil
}

func formatSpans(spans []model.Span) string {
	parts := make([]string, len(spans))
	for i, s := range spans {
		parts[i] = ftoa(s.Start) + ":" + ftoa(s.Len)
	}
	return strings.Join(parts, ";")
}

// HasIdle reports whether the trace carries recorded idle stretches.
func (t *Trace) HasIdle() bool {
	for _, j := range t.Jobs {
		if len(j.Idle) > 0 {
			return true
		}
	}
	return false
}

// Largest returns the GPU count of each team's biggest job.
func (t *Trace) Largest() map[string]int {
	m := map[string]int{}
	for _, j := range t.Jobs {
		m[j.Team] = max(m[j.Team], j.GPUs)
	}
	return m
}

func ftoa(v float64) string {
	if v == float64(int64(v)) {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'f', 3, 64)
}

// Demand returns GPU-seconds requested per team.
func (t *Trace) Demand() map[string]float64 {
	d := map[string]float64{}
	for _, j := range t.Jobs {
		d[j.Team] += float64(j.GPUs) * j.Duration
	}
	return d
}

// Span is the time from the first submit to the last job's end if every job
// had started on submit; used only for reporting.
func (t *Trace) Span() float64 {
	end := 0.0
	for _, j := range t.Jobs {
		if e := j.Submit + j.Duration; e > end {
			end = e
		}
	}
	return end
}

// Window keeps jobs submitted in [from, to) seconds and rebases submit times
// so the first kept job submits at zero when rebase is set.
func (t *Trace) Window(from, to float64, rebase bool) *Trace {
	out := &Trace{Source: t.Source}
	for _, j := range t.Jobs {
		if j.Submit >= from && (to <= 0 || j.Submit < to) {
			c := *j
			if rebase {
				c.Submit -= from
			}
			out.Jobs = append(out.Jobs, &c)
		}
	}
	return out
}

// Repeat returns the jobs n times over, each copy shifted by some seconds.
func (t *Trace) Repeat(n int, shift float64) *Trace {
	out := &Trace{Source: t.Source, Jobs: make([]*model.Job, 0, n*len(t.Jobs))}
	for i := range n {
		for _, j := range t.Jobs {
			c := *j
			c.ID = fmt.Sprintf("%s.%d", j.ID, i)
			c.Submit += float64(i) * shift
			out.Jobs = append(out.Jobs, &c)
		}
	}
	out.Sort()
	return out
}

// Stats summarises a trace for printing.
type Stats struct {
	Jobs      int
	Teams     int
	GPUHours  float64
	SpanDays  float64
	MaxGPUs   int
	MultiNode int
}

// Stats computes a summary.
func (t *Trace) Stats() Stats {
	s := Stats{Jobs: len(t.Jobs)}
	teams := map[string]bool{}
	for _, j := range t.Jobs {
		teams[j.Team] = true
		s.GPUHours += float64(j.GPUs) * j.Duration / 3600
		if j.GPUs > s.MaxGPUs {
			s.MaxGPUs = j.GPUs
		}
		if j.TraceNodes > 1 {
			s.MultiNode++
		}
	}
	s.Teams = len(teams)
	s.SpanDays = t.Span() / 86400
	return s
}
