package sim

import (
	"math/rand"
	"sort"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
)

// Failure takes one node out of service. Times are seconds; At is on the
// trace's clock.
type Failure struct {
	Node   int // index into Cluster.Nodes
	At     float64
	Repair float64
}

// RandomFailures draws failures for every node between two times, with
// exponential gaps of mean mtbf. A node keeps its failures whatever the policy
// does, so every policy faces the same ones.
func RandomFailures(c *model.Cluster, from, to, mtbf, repair float64, seed int64) []Failure {
	var out []Failure
	for i := range c.Nodes {
		rng := rand.New(rand.NewSource(seed*1_000_003 + int64(i)))
		for t := from + rng.ExpFloat64()*mtbf; t < to; t += repair + rng.ExpFloat64()*mtbf {
			out = append(out, Failure{Node: i, At: t, Repair: repair})
		}
	}
	return out
}

// failNode stops every job on the node and takes its GPUs away.
func (st *State) failNode(i int) {
	ns := &st.Nodes[i]
	var hit []*Running
	for _, r := range st.Running {
		for _, s := range r.Slots {
			if s.Node == i {
				hit = append(hit, r)
				break
			}
		}
	}
	sort.Slice(hit, func(a, b int) bool { return hit[a].Job.ID < hit[b].Job.ID })
	for _, r := range hit {
		st.Metrics.FailureLostGPUHours += st.interrupt(r, EndFailed) / 3600
		st.Metrics.FailedRuns++
		st.Enqueue(r.Job)
	}
	st.Metrics.NodeFailures++
	// Every GPU on the node is free now, so the node counts as unused.
	st.setDown(ns, true)
	if st.obs != nil {
		st.obs.Node(st.Now, i, true)
	}
}

func (st *State) repairNode(i int) {
	st.setDown(&st.Nodes[i], false)
	if st.obs != nil {
		st.obs.Node(st.Now, i, false)
	}
}

func (st *State) setDown(ns *NodeState, down bool) {
	n := ns.Node.GPUs
	if down {
		n = -n
	}
	ns.Down = down
	for g := range ns.Free {
		ns.Free[g] = !down
	}
	ns.FreeCount += n
	st.FreeGPUs += n
	st.FreeByType[ns.Node.GPUType] += n
	st.downGPUs -= n
}
