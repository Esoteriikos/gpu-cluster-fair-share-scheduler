package trace

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// Philly job log schema (msr-fiddle/philly-traces, cluster_job_log).
type phillyJob struct {
	Status    string `json:"status"`
	VC        string `json:"vc"`
	JobID     string `json:"jobid"`
	User      string `json:"user"`
	Submitted string `json:"submitted_time"`
	Attempts  []struct {
		Start  string `json:"start_time"`
		End    string `json:"end_time"`
		Detail []struct {
			IP   string   `json:"ip"`
			GPUs []string `json:"gpus"`
		} `json:"detail"`
	} `json:"attempts"`
}

// PhillyReport says what the converter kept and dropped.
type PhillyReport struct {
	Total        int
	Kept         int
	NoAttempts   int
	NoGPUs       int
	BadTimes     int
	StillRunning int
	ZeroDuration int
	Start        time.Time

	// holds is which GPUs each job held when, per machine, for AddPhillyIdle.
	holds map[string][]hold
}

// Holds returns the per-machine GPU holds, for AddPhillyIdle.
func (r *PhillyReport) Holds() map[string][]hold { return r.holds }

const phillyTime = "2006-01-02 15:04:05"

// ConvertPhilly reads the raw cluster_job_log JSON and returns a compact
// trace. Each job's duration is the sum of its attempts (every attempt held
// GPUs), its GPU count the largest any attempt used, and trace_nodes the
// number of servers the last attempt spanned.
func ConvertPhilly(r io.Reader) (*Trace, PhillyReport, error) {
	var raw []phillyJob
	dec := json.NewDecoder(bufio.NewReaderSize(r, 1<<20))
	if err := dec.Decode(&raw); err != nil {
		return nil, PhillyReport{}, fmt.Errorf("decode job log: %w", err)
	}
	rep := PhillyReport{Total: len(raw)}
	type parsed struct {
		job    *model.Job
		submit time.Time
		holds  map[string][]hold
	}
	var kept []parsed
	for _, pj := range raw {
		if len(pj.Attempts) == 0 {
			rep.NoAttempts++
			continue
		}
		sub, err := time.Parse(phillyTime, pj.Submitted)
		if err != nil {
			rep.BadTimes++
			continue
		}
		var dur float64
		gpus := 0
		nodes := 0
		var firstStart time.Time
		held := map[string][]hold{}
		bad := false
		running := false
		for i, a := range pj.Attempts {
			if a.Start == "" || a.Start == "None" {
				bad = true
				break
			}
			st, err := time.Parse(phillyTime, a.Start)
			if err != nil {
				bad = true
				break
			}
			if firstStart.IsZero() || st.Before(firstStart) {
				firstStart = st
			}
			if a.End == "" || a.End == "None" {
				if i == len(pj.Attempts)-1 {
					running = true
				} else {
					bad = true
				}
				break
			}
			en, err := time.Parse(phillyTime, a.End)
			if err != nil {
				bad = true
				break
			}
			g := 0
			ips := map[string]bool{}
			for _, d := range a.Detail {
				g += len(d.GPUs)
				ips[d.IP] = true
				h := hold{
					start: int32(st.Sub(phillyEpoch).Minutes()), end: int32(en.Sub(phillyEpoch).Minutes()),
					offset: int32(dur / 60),
				}
				for _, name := range d.GPUs {
					if i, err := strconv.Atoi(strings.TrimPrefix(name, "gpu")); err == nil && i < 8 {
						h.gpus |= 1 << i
					}
				}
				held[d.IP] = append(held[d.IP], h)
			}
			if d := en.Sub(st).Seconds(); d > 0 {
				dur += d
			}
			if g > gpus {
				gpus = g
			}
			nodes = len(ips)
		}
		if running {
			rep.StillRunning++
			continue
		}
		if bad {
			rep.BadTimes++
			continue
		}
		if gpus == 0 {
			rep.NoGPUs++
			continue
		}
		if dur <= 0 {
			rep.ZeroDuration++
			continue
		}
		j := &model.Job{
			ID: pj.JobID, Team: pj.VC, User: pj.User, GPUs: gpus,
			Duration: math.Round(dur), Status: pj.Status, TraceNodes: nodes, Gang: true,
		}
		if w := firstStart.Sub(sub).Seconds(); w > 0 {
			j.TraceWait = math.Round(w)
		}
		kept = append(kept, parsed{job: j, submit: sub, holds: held})
	}
	if len(kept) == 0 {
		return nil, rep, fmt.Errorf("no usable jobs in log")
	}
	sort.Slice(kept, func(a, b int) bool { return kept[a].submit.Before(kept[b].submit) })
	rep.Start = kept[0].submit
	t := &Trace{Source: "philly"}
	for _, p := range kept {
		p.job.Submit = math.Round(p.submit.Sub(rep.Start).Seconds())
		p.job.Estimate = p.job.Duration
		t.Jobs = append(t.Jobs, p.job)
	}
	rep.Kept = len(t.Jobs)
	// Stable against the order above, so index i of kept is not job i after
	// this sort; look holds up by job.
	t.Sort()
	index := make(map[*model.Job]int32, len(t.Jobs))
	for i, j := range t.Jobs {
		index[j] = int32(i)
	}
	rep.holds = map[string][]hold{}
	for _, p := range kept {
		for machine, hs := range p.holds {
			for _, h := range hs {
				h.job = index[p.job]
				rep.holds[machine] = append(rep.holds[machine], h)
			}
		}
	}
	return t, rep, nil
}

// ConvertPhillyFile is ConvertPhilly on a path.
func ConvertPhillyFile(path string) (*Trace, PhillyReport, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, PhillyReport{}, err
	}
	defer f.Close()
	return ConvertPhilly(f)
}

// PhillyCluster builds a cluster from cluster_machine_list
// (machineId, number of GPUs, single GPU mem). The trace gives no racks or
// NVLink, so nodes are grouped into racks of rackSize in file order and
// 8-GPU nodes get two 4-GPU NVLink domains. GPU type is the memory size.
func PhillyCluster(r io.Reader, rackSize int) (*model.Cluster, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	cr.TrimLeadingSpace = true
	c := &model.Cluster{Name: "philly", Source: "msr-fiddle/philly-traces cluster_machine_list", Defaults: model.Defaults{CPUPerGPU: 4, MemGBPerGPU: 32}}
	i := 0
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(rec) < 2 {
			continue
		}
		g, err := strconv.Atoi(strings.TrimSpace(rec[1]))
		if err != nil {
			continue // header row
		}
		if g <= 0 {
			continue
		}
		mem := ""
		if len(rec) > 2 {
			mem = strings.TrimSpace(rec[2])
		}
		n := model.Node{
			ID: strings.TrimSpace(rec[0]), GPUs: g, GPUType: "gpu-" + mem,
			Rack:   fmt.Sprintf("r%02d", i/rackSize),
			NVLink: model.DefaultNVLink(g),
			CPUs:   float64(g) * c.Defaults.CPUPerGPU * 1.5,
			MemGB:  float64(g) * c.Defaults.MemGBPerGPU * 1.5,
		}
		c.Nodes = append(c.Nodes, n)
		i++
	}
	if len(c.Nodes) == 0 {
		return nil, fmt.Errorf("machine list has no GPU nodes")
	}
	return c, nil
}
