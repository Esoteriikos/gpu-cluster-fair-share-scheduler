package trace

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// hold is one stretch of time during which a job held some GPUs of one
// machine. Times are minutes since phillyEpoch in the cluster's local time,
// which is how both the job log and the utilisation table are written.
type hold struct {
	start, end int32 // [start, end)
	gpus       uint8 // bit per GPU index
	job        int32
	offset     int32 // minutes the job had run before this attempt
}

var phillyEpoch = time.Date(2017, 8, 1, 0, 0, 0, 0, time.UTC)

const noSample = 255

// UtilReport says how much of the trace the utilisation table covers.
type UtilReport struct {
	Rows           int
	JobMinutes     int64 // job-minutes the job log says GPUs were held
	CoveredMinutes int64 // of those, minutes with a recorded sample
	JobsWithIdle   int
	Spans          int
	IdleGPUHours   float64
	CoveredGPUHrs  float64
}

// AddPhillyIdle reads cluster_gpu_util (per-minute nvidia-smi utilisation of
// every GPU) and records on each job the stretches in which all of its GPUs
// stayed below threshold percent for at least minMinutes. A minute with no
// sample ends a stretch, so missing data is never counted as idle.
func AddPhillyIdle(t *Trace, holds map[string][]hold, util io.Reader, threshold float64, minMinutes int) (UtilReport, error) {
	var rep UtilReport
	// peak[j][m] is the highest utilisation of any of job j's GPUs in minute m
	// of its run.
	peak := make([][]uint8, len(t.Jobs))
	for i, j := range t.Jobs {
		p := make([]uint8, int(j.Duration/60)+1)
		for k := range p {
			p[k] = noSample
		}
		peak[i] = p
		rep.JobMinutes += int64(len(p))
	}
	for _, hs := range holds {
		sort.Slice(hs, func(a, b int) bool { return hs[a].start < hs[b].start })
	}

	// Rows are grouped by machine and ordered by time inside a group, so a
	// cursor per group finds the holds that cover each row.
	var machine string
	var hs, active []hold
	next, lastMin := 0, int32(0)
	sc := bufio.NewScanner(bufio.NewReaderSize(util, 1<<20))
	sc.Buffer(make([]byte, 1<<16), 1<<20)
	for sc.Scan() {
		line := sc.Bytes()
		c1 := bytes.IndexByte(line, ',')
		if c1 < 19 || line[0] != '2' {
			continue // header
		}
		c2 := bytes.IndexByte(line[c1+1:], ',')
		if c2 < 0 {
			continue
		}
		min, err := phillyMinute(line[:19])
		if err != nil {
			return rep, err
		}
		rep.Rows++
		if id := line[c1+1 : c1+1+c2]; string(id) != machine || min < lastMin {
			machine = string(id)
			hs, active, next = holds[machine], active[:0], 0
		}
		lastMin = min
		for next < len(hs) && hs[next].start <= min {
			active = append(active, hs[next])
			next++
		}
		if len(active) == 0 {
			continue
		}
		var vals [8]uint8
		parseUtil(line[c1+c2+2:], threshold, &vals)
		kept := active[:0]
		for _, h := range active {
			if h.end <= min {
				continue
			}
			kept = append(kept, h)
			p := peak[h.job]
			at := int(h.offset + min - h.start)
			if at < 0 || at >= len(p) {
				continue
			}
			for g := 0; g < 8; g++ {
				if h.gpus&(1<<g) == 0 || vals[g] == noSample {
					continue
				}
				if p[at] == noSample || vals[g] > p[at] {
					p[at] = vals[g]
				}
			}
		}
		active = kept
	}
	if err := sc.Err(); err != nil {
		return rep, fmt.Errorf("utilisation table: %w", err)
	}

	for i, j := range t.Jobs {
		j.Idle = nil
		idleMin, covered := 0, 0
		start := -1
		flush := func(end int) {
			if start >= 0 && end-start >= minMinutes {
				s := model.Span{Start: float64(start) * 60, Len: float64(end-start) * 60}
				s.Len = min(s.Len, j.Duration-s.Start)
				j.Idle = append(j.Idle, s)
				idleMin += end - start
			}
			start = -1
		}
		for m, v := range peak[i] {
			if v != noSample {
				covered++
			}
			if v == 0 {
				if start < 0 {
					start = m
				}
			} else {
				flush(m)
			}
		}
		flush(len(peak[i]))
		rep.CoveredMinutes += int64(covered)
		rep.CoveredGPUHrs += float64(covered*j.GPUs) / 60
		if len(j.Idle) > 0 {
			rep.JobsWithIdle++
			rep.Spans += len(j.Idle)
			rep.IdleGPUHours += float64(idleMin*j.GPUs) / 60
		}
	}
	return rep, nil
}

// parseUtil fills vals with 0 for a value below threshold, 1 for one above,
// and noSample for a missing or "NA" value.
func parseUtil(b []byte, threshold float64, vals *[8]uint8) {
	for g := range vals {
		vals[g] = noSample
	}
	for g := 0; g < 8 && len(b) > 0; g++ {
		f := b
		if i := bytes.IndexByte(b, ','); i >= 0 {
			f, b = b[:i], b[i+1:]
		} else {
			b = nil
		}
		if v, err := strconv.ParseFloat(string(bytes.TrimSpace(f)), 64); err == nil {
			vals[g] = 1
			if v < threshold {
				vals[g] = 0
			}
		}
	}
}

// phillyMinute parses "2006-01-02 15:04:05" into minutes since phillyEpoch.
// time.Parse is too slow for tens of millions of rows.
func phillyMinute(b []byte) (int32, error) {
	n := func(i, j int) int {
		v := 0
		for ; i < j; i++ {
			v = v*10 + int(b[i]-'0')
		}
		return v
	}
	if len(b) < 19 || b[4] != '-' || b[13] != ':' {
		return 0, fmt.Errorf("bad time %q", b)
	}
	days := daysTo[n(5, 7)] + n(8, 10)
	return int32((days*24+n(11, 13))*60 + n(14, 16)), nil
}

// daysTo[m] + day of month is the day number since phillyEpoch in 2017.
var daysTo = func() (d [13]int) {
	for m := 1; m <= 12; m++ {
		d[m] = int(time.Date(2017, time.Month(m), 1, 0, 0, 0, 0, time.UTC).Sub(phillyEpoch).Hours()/24) - 1
	}
	return
}()
