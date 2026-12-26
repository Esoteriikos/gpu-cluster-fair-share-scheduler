package sim

import (
	"sort"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// NewLive returns the state of a cluster that is running now, so a policy can
// decide for it exactly as it does in a replay. The caller adds what is
// already on the nodes with Hold and Block and the waiting jobs with Enqueue,
// runs one Round, and acts on the calls to start and stop. A stopped job is
// not queued again: whoever owns it submits it again.
func NewLive(c *model.Cluster, opts Options, now float64, start, stop func(*Running)) *State {
	st := newState(c, opts)
	st.Now = now
	st.Metrics = newMetrics()
	st.onStart, st.onStop = start, stop
	return st
}

// Hold records a job that already has its GPUs, given as a count per node
// index. GPUs that a node does not have count towards the team's share only.
// savedAt is when the job last wrote a checkpoint, or zero if it never did.
func (st *State) Hold(j *model.Job, gpus map[int]int, start, savedAt float64) *Running {
	ts := st.TeamOf(j)
	ts.Usage = ts.Usage.Add(j.Request(st.Cluster.Defaults))
	r := &Running{Job: j, Start: start, SavedAt: savedAt, Slow: 1, Nodes: len(gpus), Team: ts}
	nodes := make([]int, 0, len(gpus))
	for ni := range gpus {
		nodes = append(nodes, ni)
	}
	sort.Ints(nodes)
	for _, ni := range nodes {
		r.Slots = append(r.Slots, st.take(ni, gpus[ni])...)
		r.GPUType = st.Nodes[ni].Node.GPUType
	}
	st.Running[j.ID] = r
	return r
}

// Block takes GPUs out of use that no team's job holds, such as those of a
// pod that is shutting down.
func (st *State) Block(node, gpus int) { st.take(node, gpus) }

// take marks up to n free GPUs of a node busy.
func (st *State) take(node, n int) []Slot {
	ns := &st.Nodes[node]
	var out []Slot
	for g := range ns.Free {
		if len(out) == n {
			break
		}
		if ns.Free[g] {
			out = append(out, Slot{Node: node, GPU: g})
			st.occupy(out[len(out)-1])
		}
	}
	return out
}
