// Package sim is a discrete-event simulator for GPU cluster scheduling. It
// owns the cluster state and the event loop; policies in package sched
// decide what to start and what to preempt.
package sim

import (
	"fmt"
	"sort"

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

// Running is a placed job.
type Running struct {
	Job       *model.Job
	Slots     []Slot
	Start     float64 // when this run began
	End       float64 // when it will finish if not preempted
	Remaining float64 // work left at Start
	Nodes     int
	gen       int
	idle      idleSample
	// IdleFrom and IdleTo bound the job's idle stretch in absolute time for
	// this run; zero when none.
	IdleFrom, IdleTo float64
}

// TeamState is a team's queue and usage.
type TeamState struct {
	Team  *model.Team
	Queue []*model.Job
	Usage model.Resources
	// Waits collects queue waits (first start minus submit) for finished
	// and started jobs.
	Waits      []float64
	Turnaround []float64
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

	maxNodeGPUs int
	onStart     func(r *Running)
	queued      int
	// FirstStart records the first start time per job id, so a preempted
	// job's wait is not counted twice.
	firstStart map[string]float64
	// BlockedByFragmentation is set by a scheduler when the head job had
	// enough free GPUs cluster-wide but no placement; the simulator counts
	// it per round.
	BlockedByFragmentation bool
}

func newState(c *model.Cluster, opts Options) *State {
	st := &State{
		Cluster: c, FreeByType: map[string]int{}, CapByType: map[string]int{},
		Teams: map[string]*TeamState{}, Running: map[string]*Running{},
		Cap: c.Capacity(), Opts: opts, firstStart: map[string]float64{},
	}
	for i := range c.Nodes {
		n := &c.Nodes[i]
		ns := NodeState{Node: n, Free: make([]bool, n.GPUs), FreeCount: n.GPUs}
		for g := range ns.Free {
			ns.Free[g] = true
		}
		st.Nodes = append(st.Nodes, ns)
		st.FreeGPUs += n.GPUs
		st.FreeByType[n.GPUType] += n.GPUs
		st.CapByType[n.GPUType] += n.GPUs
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
		ns.Free[s.GPU] = false
		ns.FreeCount--
		st.FreeGPUs--
		st.FreeByType[ns.Node.GPUType]--
		nodes[s.Node] = true
	}
	ts := st.TeamOf(j)
	ts.Usage = ts.Usage.Add(j.Request(st.Cluster.Defaults))
	remaining := j.Duration
	if rem, ok := st.Metrics.remaining[j.ID]; ok {
		remaining = rem
	}
	r := &Running{Job: j, Slots: slots, Start: st.Now, End: st.Now + remaining, Remaining: remaining, Nodes: len(nodes)}
	st.Running[j.ID] = r
	if _, seen := st.firstStart[j.ID]; !seen {
		st.firstStart[j.ID] = st.Now
		wait := st.Now - j.Submit
		ts.Waits = append(ts.Waits, wait)
		ts.Started++
		st.Metrics.recordStart(j, r, wait)
	}
	st.Metrics.placements++
	if r.Nodes > 1 {
		st.Metrics.MultiNodePlacements++
	}
	if st.onStart != nil {
		st.onStart(r)
	}
	return r
}

// release frees a running job's GPUs and usage.
func (st *State) release(r *Running) {
	for _, s := range r.Slots {
		ns := &st.Nodes[s.Node]
		ns.Free[s.GPU] = true
		ns.FreeCount++
		st.FreeGPUs++
		st.FreeByType[ns.Node.GPUType]++
	}
	ts := st.TeamOf(r.Job)
	ts.Usage = ts.Usage.Sub(r.Job.Request(st.Cluster.Defaults))
	delete(st.Running, r.Job.ID)
	r.gen++
}

// Preempt stops a running job, re-queues it and charges the lost work.
// With the level 1 restart model the job starts from scratch next time.
func (st *State) Preempt(r *Running) {
	ran := st.Now - r.Start
	st.release(r)
	ts := st.TeamOf(r.Job)
	ts.Preempted++
	r.Job.AddPreemption()
	st.Metrics.Preemptions++
	st.Metrics.LostGPUHours += ran * float64(r.Job.GPUs) / 3600
	ts.GPUSeconds += ran * float64(r.Job.GPUs)
	delete(st.Metrics.remaining, r.Job.ID)
	st.Enqueue(r.Job)
}

// Reclaim stops an idle job: its GPUs return to the pool, the idle stretch
// that remained is counted as recovered, and the job keeps the work it has
// done. It is re-queued with the remaining work.
func (st *State) Reclaim(r *Running) {
	elapsed := st.Now - r.Start
	idleLeft := 0.0
	if r.IdleTo > st.Now {
		idleLeft = r.IdleTo - st.Now
	}
	falseReclaim := idleLeft < st.Opts.Idle.Grace
	st.release(r)
	ts := st.TeamOf(r.Job)
	ts.Reclaimed++
	ts.GPUSeconds += elapsed * float64(r.Job.GPUs)
	remaining := r.Remaining - elapsed - idleLeft
	if remaining < 60 {
		remaining = 60
	}
	st.Metrics.remaining[r.Job.ID] = remaining
	// The idle stretch is spent; the job will not idle again.
	r.Job.IdleLength = 0
	st.Metrics.Reclaims++
	st.Metrics.RecoveredGPUHours += idleLeft * float64(r.Job.GPUs) / 3600
	if falseReclaim {
		st.Metrics.FalseReclaims++
	}
	st.Enqueue(r.Job)
}

// complete finishes a running job.
func (st *State) complete(r *Running) {
	ran := st.Now - r.Start
	st.release(r)
	ts := st.TeamOf(r.Job)
	ts.Finished++
	ts.GPUSeconds += ran * float64(r.Job.GPUs)
	ts.Turnaround = append(ts.Turnaround, st.Now-r.Job.Submit)
	delete(st.Metrics.remaining, r.Job.ID)
	st.Metrics.Completed++
}

// OverQuota reports whether a team holds more GPUs than its quota.
func (ts *TeamState) OverQuota() bool { return ts.Usage.GPU > float64(ts.Team.Quota) }

// Share is the team's weighted dominant share.
func (ts *TeamState) Share(cap model.Resources) float64 {
	return ts.Usage.DominantShare(cap) / ts.Team.Weight
}
