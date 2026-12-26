// Package sim is a discrete-event simulator for GPU cluster scheduling. It
// owns the cluster state and the event loop; policies in package sched
// decide what to start and what to preempt.
package sim

import (
	"fmt"
	"math"
	"sort"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/dcgm"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// Slot is one GPU: node index into Cluster.Nodes and GPU index on the node.
type Slot struct {
	Node int
	GPU  int
}

// NodeState is the free map of one node.
type NodeState struct {
	Node      *model.Node
	Free      []bool
	FreeCount int
	// Down means the node failed and is not repaired: none of its GPUs are free.
	Down bool
}

// partial is the node's free GPUs if it is partly used, else zero.
func (n *NodeState) partial() int {
	if n.FreeCount == n.Node.GPUs {
		return 0
	}
	return n.FreeCount
}

// FreeInDomain counts free GPUs in NVLink domain d.
func (n *NodeState) FreeInDomain(d int) int {
	if len(n.Node.NVLink) == 0 {
		return n.FreeCount
	}
	c := 0
	for _, g := range n.Node.NVLink[d] {
		if n.Free[g] {
			c++
		}
	}
	return c
}

// Running is a placed job. Progress is measured as an offset into the job's
// own run: a job starts at From and finishes at offset Duration. Slow
// stretches wall time when the placement is worse than the job could have had.
type Running struct {
	Job   *model.Job
	Slots []Slot
	Start float64
	End   float64
	From  float64
	Slow  float64
	// Setup is the time spent loading a checkpoint before work goes on.
	Setup float64
	Nodes int
	Team  *TeamState
	// GPUType is the type of the node the job runs on.
	GPUType string
	// SavedAt is when a job on a live cluster last wrote a checkpoint. Zero
	// means it is worked out from Options.CheckpointEvery.
	SavedAt float64

	dead        bool // left its GPUs; pending completion event is stale
	flaggedIdle bool
}

// WallTime is when the run reaches an offset of the job, if it lasts that long.
func (r *Running) WallTime(offset float64) float64 {
	return r.Start + r.Setup + (offset-r.From)*r.Slow
}

func (r *Running) offset(now float64) float64 {
	return r.From + max(0, now-r.Start-r.Setup)/r.Slow
}

// checkpoint is the offset the job would resume from if it stopped now.
func (st *State) checkpoint(r *Running) float64 {
	every := st.Opts.CheckpointEvery
	if every <= 0 {
		return r.From
	}
	return r.From + math.Floor((r.offset(st.Now)-r.From)/every)*every
}

// StopCost is the time each of the job's GPUs would have wasted if it were
// stopped now: this run's setup, the work since the last checkpoint, and the
// setup of the run that resumes it.
func (st *State) StopCost(r *Running) float64 {
	if r.SavedAt > 0 {
		return st.Now - max(r.SavedAt, r.Start) + st.Opts.RestartCost
	}
	at := st.checkpoint(r)
	cost := st.Now - r.Start - (at-r.From)*r.Slow
	if at > 0 {
		cost += st.Opts.RestartCost
	}
	return cost
}

// EstimatedEnd is when the scheduler expects the job to finish, from its
// estimate. It never looks at the actual duration.
func (r *Running) EstimatedEnd() float64 {
	left := r.Job.Estimate
	if r.From > 0 {
		left = r.Job.Estimate * (1 - r.From/r.Job.Duration)
	}
	return r.Start + r.Setup + left*r.Slow
}

// TeamState is a team's queue and usage.
type TeamState struct {
	Team  *model.Team
	Queue []*model.Job
	Usage model.Resources
	// Waits is first start minus submit. Delays is completion minus submit
	// minus the job's duration: all time lost to queueing, preemption,
	// reruns and slow placements.
	Waits      []float64
	Delays     []float64
	Starved    int
	Started    int
	Finished   int
	Preempted  int
	Reclaimed  int
	GPUSeconds float64
}

// State is everything a scheduler may look at or change.
type State struct {
	Cluster  *model.Cluster
	Now      float64
	Nodes    []NodeState
	FreeGPUs int
	// FreeByType is free GPUs per GPU type; "" is never a key.
	FreeByType map[string]int
	CapByType  map[string]int
	Teams      map[string]*TeamState
	TeamList   []*TeamState
	Running    map[string]*Running
	Cap        model.Resources
	Metrics    *Metrics
	Opts       Options

	maxNodeGPUs       int
	maxNodeByType     map[string]int
	totalGPUs         int
	downGPUs          int // GPUs on failed nodes
	partialFree       int // free GPUs on nodes that are partly used
	detector          *dcgm.Detector
	lastIdleSample    float64
	largeWaits        []float64
	lastStarveCheck   float64
	onStart           func(r *Running)
	onStop            func(r *Running)
	onReturn          func(j *model.Job, at float64)
	queued            int
	obs               Observer
	reasons, reported []reason // by Job.Seq
	changed           []*model.Job
	round             int
	// started marks jobs whose first start is recorded, so a preempted job's
	// wait is not counted twice.
	started map[string]bool
	// progress is the offset a reclaimed job resumes from.
	progress map[string]float64
}

func newState(c *model.Cluster, opts Options) *State {
	st := &State{
		Cluster: c, FreeByType: map[string]int{}, CapByType: map[string]int{}, maxNodeByType: map[string]int{},
		Teams: map[string]*TeamState{}, Running: map[string]*Running{},
		Cap: c.Capacity(), Opts: opts, started: map[string]bool{}, progress: map[string]float64{},
		detector: &dcgm.Detector{Window: opts.Idle.Window, Threshold: opts.Idle.Threshold, Interval: opts.Idle.Interval},
	}
	for i := range c.Nodes {
		n := &c.Nodes[i]
		ns := NodeState{Node: n, Free: make([]bool, n.GPUs), FreeCount: n.GPUs}
		for g := range ns.Free {
			ns.Free[g] = true
		}
		st.Nodes = append(st.Nodes, ns)
		st.FreeGPUs += n.GPUs
		st.totalGPUs += n.GPUs
		st.FreeByType[n.GPUType] += n.GPUs
		st.CapByType[n.GPUType] += n.GPUs
		st.maxNodeByType[n.GPUType] = max(st.maxNodeByType[n.GPUType], n.GPUs)
		if n.GPUs > st.maxNodeGPUs {
			st.maxNodeGPUs = n.GPUs
		}
	}
	for i := range c.Teams {
		ts := &TeamState{Team: &c.Teams[i]}
		st.Teams[ts.Team.Name] = ts
		st.TeamList = append(st.TeamList, ts)
	}
	sort.Slice(st.TeamList, func(a, b int) bool { return st.TeamList[a].Team.Name < st.TeamList[b].Team.Name })
	return st
}

// MaxNodeGPUs is the largest node.
func (st *State) MaxNodeGPUs() int { return st.maxNodeGPUs }

// Queued is the number of waiting jobs across teams.
func (st *State) Queued() int { return st.queued }

// TeamOf returns the team state for a job, creating a zero-quota team with
// weight equal to the smallest configured weight when the trace names a
// team the cluster file does not.
func (st *State) TeamOf(j *model.Job) *TeamState {
	ts := st.Teams[j.Team]
	if ts == nil {
		w := 1.0
		for _, t := range st.TeamList {
			if t.Team.Weight < w {
				w = t.Team.Weight
			}
		}
		ts = &TeamState{Team: &model.Team{Name: j.Team, Quota: 0, Weight: w}}
		st.Teams[j.Team] = ts
		st.TeamList = append(st.TeamList, ts)
		sort.Slice(st.TeamList, func(a, b int) bool { return st.TeamList[a].Team.Name < st.TeamList[b].Team.Name })
	}
	return ts
}

// Enqueue inserts a job into its team queue, ordered by priority (high
// first) then submit time (early first).
func (st *State) Enqueue(j *model.Job) {
	ts := st.TeamOf(j)
	q := ts.Queue
	i := sort.Search(len(q), func(i int) bool {
		if q[i].Priority != j.Priority {
			return q[i].Priority < j.Priority
		}
		return q[i].Submit > j.Submit
	})
	q = append(q, nil)
	copy(q[i+1:], q[i:])
	q[i] = j
	ts.Queue = q
	st.queued++
	if st.obs != nil {
		st.reasons[j.Seq], st.reported[j.Seq] = reason{}, reason{}
		st.obs.Queued(st.Now, j)
	}
}

// Dequeue removes a job from its team queue.
func (st *State) Dequeue(j *model.Job) {
	ts := st.TeamOf(j)
	for i, q := range ts.Queue {
		if q == j {
			ts.Queue = append(ts.Queue[:i], ts.Queue[i+1:]...)
			st.queued--
			return
		}
	}
}

// Fits reports whether the job could ever run: enough GPUs of its type.
func (st *State) Fits(j *model.Job) bool {
	if j.GPUType == "" {
		return j.GPUs <= st.Cluster.TotalGPUs()
	}
	return j.GPUs <= st.CapByType[j.GPUType]
}

// FreeFor is the number of free GPUs the job may use given its type.
func (st *State) FreeFor(j *model.Job) int {
	if j.GPUType == "" {
		return st.FreeGPUs
	}
	return st.FreeByType[j.GPUType]
}

// NodeMatches says whether a node may host the job.
func (st *State) NodeMatches(n *model.Node, j *model.Job) bool {
	return j.GPUType == "" || n.GPUType == j.GPUType
}

func (st *State) occupy(s Slot) {
	ns := &st.Nodes[s.Node]
	ns.Free[s.GPU] = false
	st.partialFree -= ns.partial()
	ns.FreeCount--
	st.partialFree += ns.partial()
	st.FreeGPUs--
	st.FreeByType[ns.Node.GPUType]--
}

// Lend marks a running job's GPUs free without stopping it, to find out what
// would fit if it left. Return undoes it.
func (st *State) Lend(r *Running) {
	st.Free(r.Slots)
}

// Free gives back slots got from Take.
func (st *State) Free(slots []Slot) {
	for _, s := range slots {
		st.vacate(s)
	}
}

// Return undoes Lend.
func (st *State) Return(r *Running) {
	for _, s := range r.Slots {
		st.occupy(s)
	}
}

func (st *State) vacate(s Slot) {
	ns := &st.Nodes[s.Node]
	ns.Free[s.GPU] = true
	st.partialFree -= ns.partial()
	ns.FreeCount++
	st.partialFree += ns.partial()
	st.FreeGPUs++
	st.FreeByType[ns.Node.GPUType]++
}

// Start places a queued job on the given slots now.
func (st *State) Start(j *model.Job, slots []Slot) *Running {
	if len(slots) != j.GPUs {
		panic(fmt.Sprintf("job %s needs %d GPUs, got %d slots", j.ID, j.GPUs, len(slots)))
	}
	st.Dequeue(j)
	nodes := map[int]bool{}
	for _, s := range slots {
		ns := &st.Nodes[s.Node]
		if !ns.Free[s.GPU] {
			panic(fmt.Sprintf("slot %v already busy", s))
		}
		st.occupy(s)
		nodes[s.Node] = true
	}
	ts := st.TeamOf(j)
	ts.Usage = ts.Usage.Add(j.Request(st.Cluster.Defaults))
	r := &Running{Job: j, Slots: slots, Start: st.Now, From: st.progress[j.ID], Slow: 1, Nodes: len(nodes), Team: ts, GPUType: st.Nodes[slots[0].Node].Node.GPUType}
	st.recordPlacement(r)
	if r.From > 0 {
		r.Setup = st.Opts.RestartCost
	}
	r.End = st.Now + r.Setup + (j.Duration-r.From)*r.Slow
	st.Running[j.ID] = r
	if !st.started[j.ID] {
		st.started[j.ID] = true
		ts.Waits = append(ts.Waits, st.Now-j.Submit)
		if j.GPUs > st.maxNodeGPUs {
			st.largeWaits = append(st.largeWaits, st.Now-j.Submit)
		}
	}
	if st.onStart != nil {
		st.onStart(r)
	}
	if st.obs != nil {
		st.obs.Started(st.Now, r)
	}
	return r
}

// Splits says whether slots put a job on several nodes although one node it
// may use could hold it.
func (st *State) Splits(j *model.Job, slots []Slot) bool {
	largest := st.maxNodeGPUs
	if j.GPUType != "" {
		largest = st.maxNodeByType[j.GPUType]
	}
	if j.GPUs > largest {
		return false
	}
	first := slots[0].Node
	for _, s := range slots {
		if s.Node != first {
			return true
		}
	}
	return false
}

// recordPlacement counts placements worse than the hardware allows and
// applies the spread penalty to them.
func (st *State) recordPlacement(r *Running) {
	st.Metrics.Placements++
	racks := map[string]bool{}
	domains := map[Slot]bool{}
	widest := 0
	for _, s := range r.Slots {
		n := st.Nodes[s.Node].Node
		racks[n.Rack] = true
		domains[Slot{s.Node, n.Domain(s.GPU)}] = true
		for _, d := range n.NVLink {
			widest = max(widest, len(d))
		}
	}
	if st.Splits(r.Job, r.Slots) {
		st.Metrics.SplitJobs++
		r.Slow = 1 + st.Opts.SpreadPenalty
	} else if r.Nodes == 1 && len(domains) > 1 && r.Job.GPUs <= widest {
		st.Metrics.CrossDomainJobs++
	}
	if len(racks) > 1 {
		st.Metrics.CrossRackJobs++
	}
}

// release frees a running job's GPUs and usage.
func (st *State) release(r *Running, how End) {
	if st.obs != nil {
		st.obs.Stopped(st.Now, r, how)
	}
	st.forgetIdle(r)
	st.Lend(r)
	ts := st.TeamOf(r.Job)
	ts.Usage = ts.Usage.Sub(r.Job.Request(st.Cluster.Defaults))
	delete(st.Running, r.Job.ID)
	r.dead = true
}

// Preempt stops a running job and queues it again from its last checkpoint.
func (st *State) Preempt(r *Running) {
	st.interrupt(r, EndPreempted)
	r.Team.Preempted++
	r.Job.AddPreemption()
	st.Metrics.Preemptions++
	if st.onStop != nil {
		st.onStop(r)
		return
	}
	st.Enqueue(r.Job)
}

// interrupt takes a job off its GPUs, sets it back to its last checkpoint and
// returns the GPU-seconds that wasted.
func (st *State) interrupt(r *Running, how End) float64 {
	held := (st.Now - r.Start) * float64(r.Job.GPUs)
	at := st.checkpoint(r)
	lost := held - (at-r.From)*r.Slow*float64(r.Job.GPUs)
	st.progress[r.Job.ID] = at
	st.release(r, how)
	r.Team.GPUSeconds += held
	st.lose(lost)
	return lost
}

// lose records GPU-seconds that were held without getting a job further.
func (st *State) lose(gpuSeconds float64) {
	st.Metrics.LostGPUHours += gpuSeconds / 3600
	if st.Now <= st.Metrics.windowEnd {
		st.Metrics.lostInWindow += gpuSeconds
	}
}

// Reclaim takes the GPUs of an idle job. The job keeps its progress and
// queues again when its idle stretch would have ended: whatever it was
// waiting for still takes as long, it just no longer holds GPUs meanwhile.
func (st *State) Reclaim(r *Running) {
	off := r.offset(st.Now)
	resume := off
	if span, ok := r.Job.IdleAt(off); ok {
		resume = min(span.Start+span.Len, r.Job.Duration)
	}
	skipped := resume - off
	st.release(r, EndReclaimed)
	ts := st.TeamOf(r.Job)
	st.lose(min(r.Setup, st.Now-r.Start) * float64(r.Job.GPUs))
	ts.Reclaimed++
	ts.GPUSeconds += (st.Now - r.Start) * float64(r.Job.GPUs)
	st.Metrics.Reclaims++
	st.Metrics.RecoveredGPUHours += skipped * r.Slow * float64(r.Job.GPUs) / 3600
	if skipped < st.Opts.Idle.Grace {
		st.Metrics.FalseReclaims++
	}
	if resume >= r.Job.Duration {
		// It was idle to the end: there is no work left to queue.
		st.finishJob(r)
		return
	}
	st.progress[r.Job.ID] = resume
	st.onReturn(r.Job, st.Now+skipped*r.Slow)
}

func (st *State) complete(r *Running) {
	st.release(r, EndDone)
	st.lose(r.Setup * float64(r.Job.GPUs))
	st.TeamOf(r.Job).GPUSeconds += (st.Now - r.Start) * float64(r.Job.GPUs)
	st.finishJob(r)
}

func (st *State) finishJob(r *Running) {
	ts := st.TeamOf(r.Job)
	ts.Finished++
	ts.Delays = append(ts.Delays, max(0, st.Now-r.Job.Submit-r.Job.Duration))
	st.Metrics.Completed++
}

// OverQuota reports whether a team holds more GPUs than its quota.
func (ts *TeamState) OverQuota() bool { return ts.Usage.GPU > float64(ts.Team.Quota) }

// Share is the team's weighted dominant share.
func (ts *TeamState) Share(cap model.Resources) float64 {
	return ts.Usage.DominantShare(cap) / ts.Team.Weight
}
