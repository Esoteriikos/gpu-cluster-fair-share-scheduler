package sim

import (
	"math"
	"math/rand"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// IdleOptions describe the synthetic allocated-but-idle model and the
// detector. At level 1 the utilisation samples are generated, standing in
// for DCGM samples a real cluster would provide.
type IdleOptions struct {
	// Enabled turns on sampling and detection. Reclaim says what to do:
	// "none" (detect only), "over-quota" (reclaim from teams above quota
	// when someone is waiting) or "backlog" (reclaim whenever someone waits).
	Enabled bool   `json:"enabled"`
	Reclaim string `json:"reclaim"`
	// IdleFrac of jobs longer than MinDuration get one idle stretch that
	// starts at a uniform point in the run and lasts a log-normal time with
	// median IdleMedian seconds, capped at the remaining run.
	IdleFrac    float64 `json:"idle_frac"`
	MinDuration float64 `json:"min_duration_s"`
	IdleMedian  float64 `json:"idle_median_s"`
	IdleSigma   float64 `json:"idle_sigma"`
	// Detector: a GPU is idle when the mean of the last Window seconds of
	// samples is below Threshold percent.
	Window    float64 `json:"window_s"`
	Threshold float64 `json:"threshold_pct"`
	// Grace: a reclaim within Grace seconds of the stretch's natural end
	// counts as a false reclaim.
	Grace float64 `json:"grace_s"`
	// Utilisation levels for the generated samples (percent).
	ActiveUtil float64 `json:"active_util"`
	IdleUtil   float64 `json:"idle_util"`
}

// DefaultIdleOptions model a cluster where one job in five that runs over
// an hour goes idle for a median of 40 minutes.
func DefaultIdleOptions() IdleOptions {
	return IdleOptions{
		Enabled: false, Reclaim: "over-quota",
		IdleFrac: 0.2, MinDuration: 3600, IdleMedian: 2400, IdleSigma: 0.8,
		Window: 900, Threshold: 5, Grace: 600,
		ActiveUtil: 80, IdleUtil: 1,
	}
}

type idleSample struct {
	ring  []float64
	n     int
	pos   int
	sum   float64
	flags int
}

// assignIdle gives a job its idle stretch (relative to its own run time).
func assignIdle(j *model.Job, o IdleOptions, rng *rand.Rand) {
	if !o.Enabled || j.Duration < o.MinDuration || rng.Float64() >= o.IdleFrac {
		return
	}
	start := rng.Float64() * j.Duration * 0.8
	length := o.IdleMedian * math.Exp(rng.NormFloat64()*o.IdleSigma)
	if start+length > j.Duration {
		length = j.Duration - start
	}
	if length < o.Window {
		return
	}
	j.ActiveFrac = 1 - length/j.Duration
	j.IdleStart = start
	j.IdleLength = length
}

// startIdle sets the absolute idle window for a run.
func startIdle(r *Running, now float64) {
	if r.Job.IdleLength > 0 {
		r.IdleFrom = now + r.Job.IdleStart
		r.IdleTo = r.IdleFrom + r.Job.IdleLength
	}
}

// sampleIdle draws one utilisation sample per running job and reclaims
// idle jobs under the policy. Returns true if any job was reclaimed.
func sampleIdle(st *State) bool {
	o := st.Opts.Idle
	if !o.Enabled {
		return false
	}
	size := int(o.Window / st.Opts.Tick)
	if size < 1 {
		size = 1
	}
	changed := false
	var victims []*Running
	for _, r := range st.Running {
		util := o.ActiveUtil
		if r.IdleFrom > 0 && st.Now >= r.IdleFrom && st.Now < r.IdleTo {
			util = o.IdleUtil
		}
		s := &r.idle
		if s.ring == nil {
			s.ring = make([]float64, size)
		}
		if s.n < size {
			s.n++
		} else {
			s.sum -= s.ring[s.pos]
		}
		s.ring[s.pos] = util
		s.sum += util
		s.pos = (s.pos + 1) % size
		if s.n < size {
			continue
		}
		if s.sum/float64(s.n) < o.Threshold {
			if s.flags == 0 {
				st.Metrics.IdleDetections++
			}
			s.flags++
			if shouldReclaim(st, r) {
				victims = append(victims, r)
			}
		} else {
			s.flags = 0
		}
	}
	for _, r := range victims {
		st.Reclaim(r)
		changed = true
	}
	return changed
}

func shouldReclaim(st *State, r *Running) bool {
	switch st.Opts.Idle.Reclaim {
	case "backlog":
		return st.Queued() > 0
	case "over-quota":
		return st.Queued() > 0 && st.TeamOf(r.Job).OverQuota()
	default:
		return false
	}
}

func expf(x float64) float64 { return math.Exp(x) }
