package sim

import (
	"math"
	"sort"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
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
	TurnaroundP95H  float64 `json:"turnaround_p95_h"`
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

	WaitP50Min     float64 `json:"wait_p50_min"`
	WaitP95Min     float64 `json:"wait_p95_min"`
	WaitMeanMin    float64 `json:"wait_mean_min"`
	TurnaroundP95H float64 `json:"turnaround_p95_h"`

	// Fairness: time-averaged standard deviation of weighted dominant
	// shares over teams with a backlog, and Jain's index of the same.
	// Only times when at least two teams had a backlog count.
	FairnessDeviation float64 `json:"fairness_share_stddev"`
	FairnessJain      float64 `json:"fairness_jain"`
	ContendedFraction float64 `json:"contended_time_fraction"`

	Starved int `json:"starvation_events"`

	// Utilisation: allocated GPU-time over capacity GPU-time across the
	// makespan; Busy subtracts idle stretches.
	UtilAllocated float64 `json:"util_allocated"`
	UtilBusy      float64 `json:"util_busy"`
	// Fragmentation: time-averaged fraction of free GPUs that sit on
	// partly used nodes, and rounds where the head job had enough free GPUs
	// in total but no placement.
	FragmentationFree   float64 `json:"fragmentation_free_on_partial_nodes"`
	FragmentationBlocks int     `json:"fragmentation_blocked_rounds"`
	MultiNodePlacements int     `json:"multi_node_placements"`
	SingleNodeCapable   int     `json:"single_node_capable_jobs"`

	Preemptions  int     `json:"preemptions"`
	LostGPUHours float64 `json:"lost_gpu_hours"`

	Reclaims          int     `json:"idle_reclaims"`
	FalseReclaims     int     `json:"idle_false_reclaims"`
	RecoveredGPUHours float64 `json:"idle_recovered_gpu_hours"`
	IdleGPUHours      float64 `json:"idle_gpu_hours_allocated"`

	IdleDetections int `json:"idle_detections"`

	Rounds   int           `json:"scheduler_rounds"`
	Teams    []TeamMetrics `json:"teams"`
	Settings Options       `json:"settings"`

	// internal accumulators
	allocInt     float64 // allocated GPUs integrated over time
	busyInt      float64
	fragInt      float64
	fragTime     float64
	fairDevInt   float64
	fairJainInt  float64
	fairTime     float64
	placements   int
	lastT        float64
	curAlloc     int
	curIdle      int
	curFrag      float64
	curFragValid bool
	curDev       float64
	curJain      float64
	curContended bool
	remaining    map[string]float64
	starvedFlag  map[string]bool
}

func newMetrics() *Metrics {
	return &Metrics{remaining: map[string]float64{}}
}

func (m *Metrics) recordStart(j *model.Job, r *Running, wait float64) {}

// advance integrates the current state over [lastT, now].
func (m *Metrics) advance(now float64) {
	dt := now - m.lastT
	if dt <= 0 {
		m.lastT = now
		return
	}
	m.allocInt += float64(m.curAlloc) * dt
	m.busyInt += float64(m.curAlloc-m.curIdle) * dt
	if m.curFragValid {
		m.fragInt += m.curFrag * dt
		m.fragTime += dt
	}
	if m.curContended {
		m.fairDevInt += m.curDev * dt
		m.fairJainInt += m.curJain * dt
		m.fairTime += dt
	}
	m.lastT = now
}

// snapshot recomputes the instantaneous values after a state change.
func (m *Metrics) snapshot(st *State) {
	m.curAlloc = st.Cluster.TotalGPUs() - st.FreeGPUs
	idle := 0
	for _, r := range st.Running {
		if r.IdleFrom > 0 && st.Now >= r.IdleFrom && st.Now < r.IdleTo {
			idle += r.Job.GPUs
		}
	}
	m.curIdle = idle
	// Fragmentation: free GPUs on partly used nodes / all free GPUs.
	partial := 0
	for i := range st.Nodes {
		n := &st.Nodes[i]
		if n.FreeCount > 0 && n.FreeCount < n.Node.GPUs {
			partial += n.FreeCount
		}
	}
	if st.FreeGPUs > 0 {
		m.curFrag = float64(partial) / float64(st.FreeGPUs)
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

func percentile(xs []float64, p float64) float64 {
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
	m.MakespanH = st.Now / 3600
	capTime := float64(st.Cluster.TotalGPUs()) * st.Now
	if capTime > 0 {
		m.UtilAllocated = m.allocInt / capTime
		m.UtilBusy = m.busyInt / capTime
	}
	m.IdleGPUHours = (m.allocInt - m.busyInt) / 3600
	if m.fragTime > 0 {
		m.FragmentationFree = m.fragInt / m.fragTime
	}
	if m.fairTime > 0 {
		m.FairnessDeviation = m.fairDevInt / m.fairTime
		m.FairnessJain = m.fairJainInt / m.fairTime
	} else {
		m.FairnessJain = 1
	}
	if st.Now > 0 {
		m.ContendedFraction = m.fairTime / st.Now
	}
	var allWaits, allTurn []float64
	for _, ts := range st.TeamList {
		tm := TeamMetrics{
			Team: ts.Team.Name, Quota: ts.Team.Quota, Weight: ts.Team.Weight,
			Jobs: jobsByTeam[ts.Team.Name], Finished: ts.Finished,
			WaitP50Min: percentile(ts.Waits, 0.5) / 60, WaitP95Min: percentile(ts.Waits, 0.95) / 60,
			WaitMeanMin: mean(ts.Waits) / 60, TurnaroundP95H: percentile(ts.Turnaround, 0.95) / 3600,
			Starved: ts.Starved, Preempted: ts.Preempted, Reclaimed: ts.Reclaimed,
			GPUHoursUsed: ts.GPUSeconds / 3600, GPUHoursDemand: demandByTeam[ts.Team.Name] / 3600,
		}
		if st.Now > 0 {
			tm.MeanGPUsHeld = ts.GPUSeconds / st.Now
			tm.ShareOfCapacity = tm.MeanGPUsHeld / float64(st.Cluster.TotalGPUs())
		}
		m.Teams = append(m.Teams, tm)
		m.Starved += ts.Starved
		allWaits = append(allWaits, ts.Waits...)
		allTurn = append(allTurn, ts.Turnaround...)
	}
	m.WaitP50Min = percentile(allWaits, 0.5) / 60
	m.WaitP95Min = percentile(allWaits, 0.95) / 60
	m.WaitMeanMin = mean(allWaits) / 60
	m.TurnaroundP95H = percentile(allTurn, 0.95) / 3600
}
