package trace

import (
	"fmt"
	"math"
	"math/rand"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// SynthOptions shape the synthetic generator.
type SynthOptions struct {
	Seed  int64
	Teams int
	Jobs  int
	// MeanInterarrival is the cluster-wide mean seconds between submits.
	MeanInterarrival float64
	// Burst makes every other team submit in bursts: quiet for BurstGap
	// seconds, then a burst of BurstSize jobs within BurstWidth seconds.
	Burst      bool
	BurstGap   float64
	BurstSize  int
	BurstWidth float64
	// Durations are log-normal with these parameters (seconds).
	DurMedian float64
	DurSigma  float64
	// GPUWeights gives the relative frequency of 1, 2, 4, 8, 16 and 32 GPU jobs.
	GPUWeights []float64
	// Priorities above zero are given to this fraction of jobs.
	HighPriorityFrac float64
}

// DefaultSynth is a small cluster's worth of mixed demand.
func DefaultSynth() SynthOptions {
	return SynthOptions{
		Seed: 1, Teams: 4, Jobs: 2000, MeanInterarrival: 120,
		Burst: true, BurstGap: 6 * 3600, BurstSize: 40, BurstWidth: 600,
		DurMedian: 1800, DurSigma: 1.2,
		GPUWeights:       []float64{0.45, 0.2, 0.15, 0.15, 0.04, 0.01},
		HighPriorityFrac: 0.1,
	}
}

var gpuSizes = []int{1, 2, 4, 8, 16, 32}

// Synthetic generates a trace. Teams are named team-0.. and the even
// numbered ones burst when Burst is set.
func Synthetic(o SynthOptions) *Trace {
	rng := rand.New(rand.NewSource(o.Seed))
	t := &Trace{Source: fmt.Sprintf("synthetic seed=%d", o.Seed)}
	if o.Teams <= 0 {
		o.Teams = 1
	}
	wsum := 0.0
	for _, w := range o.GPUWeights {
		wsum += w
	}
	pickGPUs := func() int {
		u := rng.Float64() * wsum
		for i, w := range o.GPUWeights {
			if u < w {
				return gpuSizes[i]
			}
			u -= w
		}
		return 1
	}
	dur := func() float64 {
		d := o.DurMedian * math.Exp(rng.NormFloat64()*o.DurSigma)
		if d < 60 {
			d = 60
		}
		return math.Round(d)
	}
	// Steady teams: Poisson arrivals. Bursty teams: gaps then bursts.
	now := 0.0
	n := 0
	burstLeft := map[int]int{}
	nextBurst := map[int]float64{}
	for i := 0; i < o.Teams; i++ {
		nextBurst[i] = rng.Float64() * o.BurstGap
	}
	for n < o.Jobs {
		now += rng.ExpFloat64() * o.MeanInterarrival
		team := rng.Intn(o.Teams)
		submit := now
		if o.Burst && team%2 == 0 {
			// Bursty team: hold jobs until its next burst window.
			if burstLeft[team] == 0 {
				if now < nextBurst[team] {
					continue
				}
				burstLeft[team] = o.BurstSize
				nextBurst[team] = now + o.BurstGap
			}
			burstLeft[team]--
			submit = nextBurst[team] - o.BurstGap + rng.Float64()*o.BurstWidth
		}
		j := &model.Job{
			ID:       fmt.Sprintf("j%06d", n),
			Team:     fmt.Sprintf("team-%d", team),
			User:     fmt.Sprintf("u%d-%d", team, rng.Intn(5)),
			GPUs:     pickGPUs(),
			Submit:   math.Round(submit),
			Duration: dur(),
			Gang:     true,
			Status:   "Pass",
		}
		if rng.Float64() < o.HighPriorityFrac {
			j.Priority = 1
		}
		j.Estimate = j.Duration
		t.Jobs = append(t.Jobs, j)
		n++
	}
	t.Sort()
	return t
}
