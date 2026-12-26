package sim

import (
	"math"
	"sort"
)

// TeamMetrics is the per-team result.
type TeamMetrics struct {
	Team            string  `json:"team"`
	Quota           int     `json:"quota"`
	Weight          float64 `json:"weight"`
	Jobs            int     `json:"jobs"`
	Finished        int     `json:"finished"`
	WaitP50Min      float64 `json:"wait_p50_min"`
	WaitP95Min      float64 `json:"wait_p95_min"`
	WaitMeanMin     float64 `json:"wait_mean_min"`
	DelayP95Min     float64 `json:"delay_p95_min"`
	Starved         int     `json:"starved"`
	Preempted       int     `json:"preempted"`
	Reclaimed       int     `json:"reclaimed"`
	GPUHoursUsed    float64 `json:"gpu_hours_used"`
	GPUHoursDemand  float64 `json:"gpu_hours_demand"`
	MeanGPUsHeld    float64 `json:"mean_gpus_held"`
	ShareOfCapacity float64 `json:"share_of_capacity"`
}

// Metrics is the whole result of one run.
type Metrics struct {
	Scheduler string `json:"scheduler"`
	Trace     string `json:"trace"`
	Cluster   string `json:"cluster"`
	GPUs      int    `json:"gpus"`
	Jobs      int    `json:"jobs"`
	Completed int    `json:"completed"`
	Dropped   int    `json:"dropped_unschedulable"`
	// NeverStarted counts jobs still queued when nothing else could run,
	// for example a job larger than its team's hard quota under fifo.
	NeverStarted int     `json:"never_started"`
	MakespanH    float64 `json:"makespan_h"`
	// TraceSpanH is the time from first submit to the last submit plus its
	// duration, the shortest the makespan could be.
	TraceSpanH float64 `json:"trace_span_h"`

	// Wait is submit to first start. Delay is everything a job lost against
	// running at once: queueing, reruns after preemption, slow placement.
	WaitP50Min  float64 `json:"wait_p50_min"`
	WaitP95Min  float64 `json:"wait_p95_min"`
	WaitMeanMin float64 `json:"wait_mean_min"`
	// LargeWaitP95Min is the wait of jobs bigger than any one node, the ones
	// a policy can starve without the overall percentiles showing it.
	LargeJobs       int     `json:"large_jobs"`
	LargeWaitP95Min float64 `json:"large_wait_p95_min"`
	LargeWaitMaxMin float64 `json:"large_wait_max_min"`
	DelayP50Min     float64 `json:"delay_p50_min"`
	DelayP95Min     float64 `json:"delay_p95_min"`
	DelayMeanMin    float64 `json:"delay_mean_min"`

	// Fairness: time-averaged standard deviation of weighted dominant
	// shares over teams with a backlog, and Jain's index of the same.
	// Only times when at least two teams had a backlog count.
	FairnessDeviation float64 `json:"fairness_share_stddev"`
	FairnessJain      float64 `json:"fairness_jain"`
	ContendedFraction float64 `json:"contended_time_fraction"`

	Starved int `json:"starvation_events"`

	// Utilisation is measured from the first submit to the last, so the tail
	// of a few long jobs does not dilute it. Useful leaves out GPU time that
	// preemption threw away; Busy leaves out recorded idle stretches.
	UtilAllocated float64 `json:"util_allocated"`
	UtilUseful    float64 `json:"util_useful"`
	UtilBusy      float64 `json:"util_busy"`
	// Fragmentation: time-averaged fraction of free GPUs that sit on partly
	// used nodes.
	FragmentationFree float64 `json:"fragmentation_free_on_partial_nodes"`
	// Placements counts starts. SplitJobs fit on one node but got several,
	// CrossDomainJobs fit in one NVLink domain but straddled two on a node,
	// CrossRackJobs spanned racks.
	Placements      int `json:"placements"`
	SplitJobs       int `json:"split_jobs"`
	CrossDomainJobs int `json:"cross_domain_jobs"`
	CrossRackJobs   int `json:"cross_rack_jobs"`

	Preemptions  int     `json:"preemptions"`
	LostGPUHours float64 `json:"lost_gpu_hours"`

	NodeFailures int `json:"node_failures"`
	// FailedRuns counts runs a node failure stopped; what they wasted is also
	// part of LostGPUHours.
	FailedRuns          int     `json:"failed_runs"`
	FailureLostGPUHours float64 `json:"failure_lost_gpu_hours"`

	Reclaims          int     `json:"idle_reclaims"`
	FalseReclaims     int     `json:"idle_false_reclaims"`
	RecoveredGPUHours float64 `json:"idle_recovered_gpu_hours"`
	IdleGPUHours      float64 `json:"idle_gpu_hours_allocated"`

	IdleDetections int `json:"idle_detections"`

	Rounds   int           `json:"scheduler_rounds"`
	Teams    []TeamMetrics `json:"teams"`
	Settings Options       `json:"settings"`

	// internal accumulators
	windowStart, windowEnd float64
	allocInt, busyInt      float64 // GPUs integrated over the submit window
	idleInt                float64 // idle allocated GPUs over the whole run
	lostInWindow           float64
	fragInt, fragTime      float64
	fairDevInt             float64
	fairJainInt, fairTime  float64
	lastT                  float64
	curAlloc, curIdle      int
	curFrag                float64
	curFragValid           bool
	curDev, curJain        float64
	curContended           bool
}

func newMetrics() *Metrics { return &Metrics{} }

func (m *Metrics) begin(first, last float64) {
	m.windowStart, m.windowEnd, m.lastT = first, last, first
}

// advance integrates the current state over [lastT, now].
func (m *Metrics) advance(now float64) {
	dt := now - m.lastT
	if dt <= 0 {
		return
	}
	if in := min(now, m.windowEnd) - m.lastT; in > 0 {
		m.allocInt += float64(m.curAlloc) * in
		m.busyInt += float64(m.curAlloc-m.curIdle) * in
		if m.curFragValid {
			m.fragInt += m.curFrag * in
			m.fragTime += in
		}
		if m.curContended {
			m.fairDevInt += m.curDev * in
			m.fairJainInt += m.curJain * in
			m.fairTime += in
		}
	}
	m.idleInt += float64(m.curIdle) * dt
	m.lastT = now
}

// snapshot recomputes the instantaneous values after a state change.
func (m *Metrics) snapshot(st *State) {
	m.curAlloc = st.totalGPUs - st.FreeGPUs - st.downGPUs
	idle := 0
	if st.Opts.Idle.Enabled {
		for _, r := range st.Running {
			if _, ok := r.Job.IdleAt(r.offset(st.Now)); ok {
				idle += r.Job.GPUs
			}
		}
	}
	m.curIdle = idle
	// Fragmentation: free GPUs on partly used nodes / all free GPUs.
	if st.FreeGPUs > 0 {
		m.curFrag = float64(st.partialFree) / float64(st.FreeGPUs)
		m.curFragValid = true
	} else {
		m.curFragValid = false
	}
	// Fairness among teams with backlog.
	var shares []float64
	for _, ts := range st.TeamList {
		if len(ts.Queue) > 0 {
			shares = append(shares, ts.Share(st.Cap))
		}
	}
	if len(shares) >= 2 {
		m.curContended = true
		m.curDev, m.curJain = deviation(shares)
	} else {
		m.curContended = false
	}
}

func deviation(x []float64) (stddev, jain float64) {
	n := float64(len(x))
	sum, sq := 0.0, 0.0
	for _, v := range x {
		sum += v
		sq += v * v
	}
	mean := sum / n
	v := sq/n - mean*mean
	if v < 0 {
		v = 0
	}
	if sq == 0 {
		return 0, 1
	}
	return math.Sqrt(v), sum * sum / (n * sq)
}

// Percentile interpolates between the two nearest values; p is 0 to 1.
func Percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	idx := p * float64(len(s)-1)
	lo := int(math.Floor(idx))
	hi := int(math.Ceil(idx))
	if lo == hi {
		return s[lo]
	}
	f := idx - float64(lo)
	return s[lo]*(1-f) + s[hi]*f
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := 0.0
	for _, v := range xs {
		s += v
	}
	return s / float64(len(xs))
}

// finish turns accumulators into the reported numbers.
func (m *Metrics) finish(st *State, jobsByTeam map[string]int, demandByTeam map[string]float64) {
	m.MakespanH = (st.Now - m.windowStart) / 3600
	window := m.windowEnd - m.windowStart
	if capTime := float64(st.Cluster.TotalGPUs()) * window; capTime > 0 {
		m.UtilAllocated = m.allocInt / capTime
		m.UtilUseful = (m.allocInt - m.lostInWindow) / capTime
		m.UtilBusy = m.busyInt / capTime
	}
	m.IdleGPUHours = m.idleInt / 3600
	if m.fragTime > 0 {
		m.FragmentationFree = m.fragInt / m.fragTime
	}
	if m.fairTime > 0 {
		m.FairnessDeviation = m.fairDevInt / m.fairTime
		m.FairnessJain = m.fairJainInt / m.fairTime
	} else {
		m.FairnessJain = 1
	}
	if window > 0 {
		m.ContendedFraction = m.fairTime / window
	}
	var allWaits, allDelays []float64
	for _, ts := range st.TeamList {
		tm := TeamMetrics{
			Team: ts.Team.Name, Quota: ts.Team.Quota, Weight: ts.Team.Weight,
			Jobs: jobsByTeam[ts.Team.Name], Finished: ts.Finished,
			WaitP50Min: Percentile(ts.Waits, 0.5) / 60, WaitP95Min: Percentile(ts.Waits, 0.95) / 60,
			WaitMeanMin: mean(ts.Waits) / 60, DelayP95Min: Percentile(ts.Delays, 0.95) / 60,
			Starved: ts.Starved, Preempted: ts.Preempted, Reclaimed: ts.Reclaimed,
			GPUHoursUsed: ts.GPUSeconds / 3600, GPUHoursDemand: demandByTeam[ts.Team.Name] / 3600,
		}
		if m.MakespanH > 0 {
			tm.MeanGPUsHeld = ts.GPUSeconds / 3600 / m.MakespanH
			tm.ShareOfCapacity = tm.MeanGPUsHeld / float64(st.Cluster.TotalGPUs())
		}
		m.Teams = append(m.Teams, tm)
		m.Starved += ts.Starved
		allWaits = append(allWaits, ts.Waits...)
		allDelays = append(allDelays, ts.Delays...)
	}
	m.WaitP50Min = Percentile(allWaits, 0.5) / 60
	m.WaitP95Min = Percentile(allWaits, 0.95) / 60
	m.WaitMeanMin = mean(allWaits) / 60
	m.LargeJobs = len(st.largeWaits)
	m.LargeWaitP95Min = Percentile(st.largeWaits, 0.95) / 60
	m.LargeWaitMaxMin = Percentile(st.largeWaits, 1) / 60
	m.DelayP50Min = Percentile(allDelays, 0.5) / 60
	m.DelayP95Min = Percentile(allDelays, 0.95) / 60
	m.DelayMeanMin = mean(allDelays) / 60
}
