// Package dcgm reads GPU utilisation in the format the NVIDIA DCGM exporter
// publishes (Prometheus text exposition) and flags GPUs that are allocated
// but idle. The simulator feeds the detector the same Sample type, so the code
// that runs against a replayed trace is the code that runs against a live
// exporter.
//
// The exporter line this package reads looks like:
//
//	DCGM_FI_DEV_GPU_UTIL{gpu="3",UUID="GPU-9f…",device="nvidia3",modelName="NVIDIA A100-SXM4-80GB",Hostname="node-17",container="train",namespace="team-a",pod="run-42-worker-0"} 97
package dcgm

import (
	"bufio"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
)

// MetricGPUUtil is the whole-GPU utilisation gauge, in percent, that the DCGM
// exporter publishes by default.
const MetricGPUUtil = "DCGM_FI_DEV_GPU_UTIL"

// Sample is one scraped value for one GPU, with the exporter's labels.
type Sample struct {
	Hostname  string
	GPU       string // exporter label "gpu": index on the host
	UUID      string
	ModelName string
	Pod       string
	Namespace string
	Container string
	// Util is DCGM_FI_DEV_GPU_UTIL in percent.
	Util float64
	// Time is the sample time in seconds (exporter timestamp when present,
	// else whatever the caller supplies).
	Time float64
}

// Key identifies one GPU across scrapes.
type Key struct{ Hostname, GPU string }

func (k Key) String() string { return k.Hostname + "/" + k.GPU }

// Key identifies the sample's GPU.
func (s Sample) Key() Key { return Key{s.Hostname, s.GPU} }

// Parse reads one exposition text scrape and returns the GPU utilisation
// samples in it, in document order. Lines for other metrics are skipped.
// now is used as the sample time when a line carries no timestamp.
func Parse(r io.Reader, now float64) ([]Sample, error) {
	var out []Sample
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		if !strings.HasPrefix(text, MetricGPUUtil) {
			continue
		}
		rest := text[len(MetricGPUUtil):]
		if rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue // another metric with this prefix
		}
		s, err := parseLine(rest, now)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		out = append(out, s)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func parseLine(rest string, now float64) (Sample, error) {
	s := Sample{Time: now}
	if rest[0] == '{' {
		end := labelsEnd(rest)
		if end < 0 {
			return s, fmt.Errorf("unterminated label set")
		}
		labels, err := parseLabels(rest[1:end])
		if err != nil {
			return s, err
		}
		s.Hostname = labels["Hostname"]
		s.GPU = labels["gpu"]
		s.UUID = labels["UUID"]
		s.ModelName = labels["modelName"]
		s.Pod = labels["pod"]
		s.Namespace = labels["namespace"]
		s.Container = labels["container"]
		rest = rest[end+1:]
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return s, fmt.Errorf("missing value")
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return s, fmt.Errorf("bad value %q", fields[0])
	}
	s.Util = v
	if len(fields) > 1 {
		if ms, err := strconv.ParseFloat(fields[1], 64); err == nil {
			s.Time = ms / 1000
		}
	}
	return s, nil
}

// labelsEnd finds the closing brace, skipping braces inside quoted values.
func labelsEnd(s string) int {
	quoted := false
	for i := 0; i < len(s); i++ {
		switch {
		case quoted && s[i] == '\\':
			i++
		case s[i] == '"':
			quoted = !quoted
		case s[i] == '}' && !quoted:
			return i
		}
	}
	return -1
}

// parseLabels handles name="value" pairs with Prometheus escaping.
func parseLabels(s string) (map[string]string, error) {
	out := map[string]string{}
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ',' || s[i] == ' ') {
			i++
		}
		if i >= len(s) {
			break
		}
		eq := strings.IndexByte(s[i:], '=')
		if eq < 0 {
			return nil, fmt.Errorf("bad label at %q", s[i:])
		}
		name := strings.TrimSpace(s[i : i+eq])
		i += eq + 1
		if i >= len(s) || s[i] != '"' {
			return nil, fmt.Errorf("label %s value is not quoted", name)
		}
		i++
		var b strings.Builder
		for i < len(s) && s[i] != '"' {
			if s[i] == '\\' && i+1 < len(s) {
				i++
				switch s[i] {
				case 'n':
					b.WriteByte('\n')
				default:
					b.WriteByte(s[i])
				}
			} else {
				b.WriteByte(s[i])
			}
			i++
		}
		if i >= len(s) {
			return nil, fmt.Errorf("label %s value is unterminated", name)
		}
		i++ // closing quote
		out[name] = b.String()
	}
	return out, nil
}

// Write emits samples as exposition text, so a scrape can be stored and read
// back with Parse.
func Write(w io.Writer, samples []Sample) error {
	bw := bufio.NewWriter(w)
	fmt.Fprintf(bw, "# HELP %s GPU utilization (in %%).\n# TYPE %s gauge\n", MetricGPUUtil, MetricGPUUtil)
	for _, s := range samples {
		fmt.Fprintf(bw, "%s{gpu=%q,UUID=%q,modelName=%q,Hostname=%q,container=%q,namespace=%q,pod=%q} %s %d\n",
			MetricGPUUtil, s.GPU, s.UUID, s.ModelName, s.Hostname, s.Container, s.Namespace, s.Pod,
			strconv.FormatFloat(s.Util, 'f', -1, 64), int64(s.Time*1000))
	}
	return bw.Flush()
}

// Detector flags a GPU as idle when the mean of the samples inside the
// trailing window is below the threshold and the window is full.
type Detector struct {
	// Window is the trailing time in seconds a GPU must look idle for.
	Window float64
	// Threshold is the utilisation percent below which a sample is idle.
	Threshold float64
	// Interval is the expected spacing of samples; the window is full once
	// it holds Window/Interval samples.
	Interval float64

	gpus map[Key]*history
}

type history struct {
	ring  []float64
	n     int
	pos   int
	sum   float64
	last  Sample
	idleN int // consecutive full windows judged idle
}

// Status is the detector's view of one GPU.
type Status struct {
	Sample Sample
	Idle   bool
	// MeanUtil is the trailing-window mean, or -1 before the window fills.
	MeanUtil float64
	// IdleSince counts consecutive samples the GPU has been flagged idle.
	IdleSince int
}

// Observe adds one sample and returns the GPU's status after it.
func (d *Detector) Observe(s Sample) Status {
	if d.gpus == nil {
		d.gpus = map[Key]*history{}
	}
	size := 1
	if d.Interval > 0 && d.Window > d.Interval {
		size = int(d.Window / d.Interval)
	}
	h := d.gpus[s.Key()]
	if h == nil || len(h.ring) != size {
		h = &history{ring: make([]float64, size)}
		d.gpus[s.Key()] = h
	}
	if h.n < size {
		h.n++
	} else {
		h.sum -= h.ring[h.pos]
	}
	h.ring[h.pos] = s.Util
	h.sum += s.Util
	h.pos = (h.pos + 1) % size
	h.last = s
	st := Status{Sample: s, MeanUtil: -1}
	if h.n < size {
		h.idleN = 0
		return st
	}
	st.MeanUtil = h.sum / float64(h.n)
	if st.MeanUtil < d.Threshold {
		h.idleN++
		st.Idle = true
	} else {
		h.idleN = 0
	}
	st.IdleSince = h.idleN
	return st
}

// Forget drops a GPU's history, for when its job ends or it is reclaimed.
func (d *Detector) Forget(key Key) { delete(d.gpus, key) }

// Idle lists the GPUs currently flagged idle, sorted by key.
func (d *Detector) Idle() []Status {
	var out []Status
	for _, h := range d.gpus {
		if h.idleN > 0 {
			out = append(out, Status{Sample: h.last, Idle: true, MeanUtil: h.sum / float64(h.n), IdleSince: h.idleN})
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Sample.Key().String() < out[b].Sample.Key().String() })
	return out
}
