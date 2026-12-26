package sim

import (
	"sort"
	"strconv"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/dcgm"
)

// IdleOptions configure idle detection and reclaim. Each running job's GPUs
// report DCGM_FI_DEV_GPU_UTIL once per Interval: IdleUtil inside the job's
// recorded idle stretches (model.Job.Idle) and ActiveUtil outside them. The
// samples go through dcgm.Detector, the code `gpusched idle` runs on a live
// exporter scrape.
type IdleOptions struct {
	Enabled bool `json:"enabled"`
	// Reclaim is "none" (detect only), "over-quota" (reclaim from teams
	// above quota when someone is waiting) or "backlog" (reclaim whenever
	// someone is waiting).
	Reclaim string `json:"reclaim"`
	// Interval is the scrape interval in seconds. Window and Threshold are
	// the detector's: idle means the mean of the last Window seconds of
	// samples is below Threshold percent.
	Interval  float64 `json:"interval_s"`
	Window    float64 `json:"window_s"`
	Threshold float64 `json:"threshold_pct"`
	// Grace: taking a job's GPUs within Grace seconds of the end of its idle
	// stretch counts as a false reclaim, because it was about to resume.
	Grace      float64 `json:"grace_s"`
	ActiveUtil float64 `json:"active_util"`
	IdleUtil   float64 `json:"idle_util"`
}

// DefaultIdleOptions scrape every five minutes and call a GPU idle after
// half an hour under five percent.
func DefaultIdleOptions() IdleOptions {
	return IdleOptions{
		Reclaim: "over-quota", Interval: 300, Window: 1800, Threshold: 5, Grace: 600,
		ActiveUtil: 80, IdleUtil: 0,
	}
}

var gpuLabel = func() (s [64]string) {
	for i := range s {
		s[i] = strconv.Itoa(i)
	}
	return
}()

func gpuName(i int) string {
	if i < len(gpuLabel) {
		return gpuLabel[i]
	}
	return strconv.Itoa(i)
}

// sampleIdle scrapes every allocated GPU, runs the detector, and reclaims
// idle jobs under the policy. It returns true if any job was reclaimed.
func sampleIdle(st *State) bool {
	o := st.Opts.Idle
	if !o.Enabled || st.Now-st.lastIdleSample < o.Interval {
		return false
	}
	st.lastIdleSample = st.Now
	var victims []*Running
	for _, r := range st.Running {
		util := o.ActiveUtil
		if _, idle := r.Job.IdleAt(r.offset(st.Now)); idle {
			util = o.IdleUtil
		}
		idleGPUs := 0
		for _, s := range r.Slots {
			n := st.Nodes[s.Node].Node
			if st.detector.Observe(dcgm.Sample{
				Hostname: n.ID, GPU: gpuName(s.GPU), ModelName: n.GPUType,
				Pod: r.Job.ID, Namespace: r.Job.Team, Util: util, Time: st.Now,
			}).Idle {
				idleGPUs++
			}
		}
		// A gang job is idle only when all of its GPUs are.
		if idleGPUs < len(r.Slots) {
			r.flaggedIdle = false
			continue
		}
		if !r.flaggedIdle {
			r.flaggedIdle = true
			st.Metrics.IdleDetections++
		}
		if o.Reclaim == "backlog" || o.Reclaim == "over-quota" && st.TeamOf(r.Job).OverQuota() {
			victims = append(victims, r)
		}
	}
	// Running is a map; fix the order so runs repeat exactly.
	sort.Slice(victims, func(a, b int) bool { return victims[a].Job.ID < victims[b].Job.ID })
	waiting := st.Queued()
	n := 0
	for _, r := range victims {
		if waiting == 0 {
			break
		}
		// Usage falls as jobs go, so check the quota again.
		if o.Reclaim == "over-quota" && !st.TeamOf(r.Job).OverQuota() {
			continue
		}
		st.Reclaim(r)
		n++
	}
	return n > 0
}

func (st *State) forgetIdle(r *Running) {
	if !st.Opts.Idle.Enabled {
		return
	}
	for _, s := range r.Slots {
		st.detector.Forget(dcgm.Key{Hostname: st.Nodes[s.Node].Node.ID, GPU: gpuName(s.GPU)})
	}
}
