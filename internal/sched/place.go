package sched

import (
	"sort"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
)

// place finds GPUs for a job. First fit takes the first node that holds the
// whole job, as the default Kubernetes scheduler would for one pod, and
// spreads over nodes in order when none does. Topology placement
// prefers one node, inside one NVLink domain, with the tightest fit; for
// jobs larger than a node it prefers the rack that needs the fewest nodes.
func (p *Policy) place(st *sim.State, j *model.Job) ([]sim.Slot, bool) {
	if st.FreeFor(j) < j.GPUs {
		return nil, false
	}
	if !p.Opts.Topology {
		return firstFit(st, j)
	}
	if j.GPUs <= st.MaxNodeGPUs() {
		if slots, ok := bestNode(st, j); ok {
			return slots, true
		}
	}
	return rackPack(st, j)
}

func firstFit(st *sim.State, j *model.Job) ([]sim.Slot, bool) {
	from := 0
	for ni := range st.Nodes {
		if n := &st.Nodes[ni]; n.FreeCount >= j.GPUs && st.NodeMatches(n.Node, j) {
			from = ni
			break
		}
	}
	slots := make([]sim.Slot, 0, j.GPUs)
	for ni := from; ni < len(st.Nodes); ni++ {
		n := &st.Nodes[ni]
		if n.FreeCount == 0 || !st.NodeMatches(n.Node, j) {
			continue
		}
		for g, free := range n.Free {
			if free {
				slots = append(slots, sim.Slot{Node: ni, GPU: g})
				if len(slots) == j.GPUs {
					return slots, true
				}
			}
		}
	}
	return nil, false
}

// bestNode picks a single node. Score: fits in one NVLink domain first,
// then the smallest leftover on the node (best fit), then node order.
func bestNode(st *sim.State, j *model.Job) ([]sim.Slot, bool) {
	best := -1
	bestDom := -1
	bestKey := [2]int{}
	for ni := range st.Nodes {
		n := &st.Nodes[ni]
		if n.FreeCount < j.GPUs || !st.NodeMatches(n.Node, j) {
			continue
		}
		dom := -1
		domLeft := 1 << 30
		for d := range n.Node.NVLink {
			if f := n.FreeInDomain(d); f >= j.GPUs && f-j.GPUs < domLeft {
				dom = d
				domLeft = f - j.GPUs
			}
		}
		inDomain := 0
		if dom >= 0 || len(n.Node.NVLink) == 0 {
			inDomain = 1
		}
		key := [2]int{1 - inDomain, n.FreeCount - j.GPUs}
		if best < 0 || key[0] < bestKey[0] || (key[0] == bestKey[0] && key[1] < bestKey[1]) {
			best = ni
			bestDom = dom
			bestKey = key
		}
	}
	if best < 0 {
		return nil, false
	}
	n := &st.Nodes[best]
	slots := make([]sim.Slot, 0, j.GPUs)
	if bestDom >= 0 {
		for _, g := range n.Node.NVLink[bestDom] {
			if n.Free[g] {
				slots = append(slots, sim.Slot{Node: best, GPU: g})
				if len(slots) == j.GPUs {
					return slots, true
				}
			}
		}
	}
	for g, free := range n.Free {
		if free && !contains(slots, best, g) {
			slots = append(slots, sim.Slot{Node: best, GPU: g})
			if len(slots) == j.GPUs {
				return slots, true
			}
		}
	}
	return nil, false
}

func contains(slots []sim.Slot, node, gpu int) bool {
	for _, s := range slots {
		if s.Node == node && s.GPU == gpu {
			return true
		}
	}
	return false
}

// rackPack spreads a job over several nodes, preferring the rack that can
// hold it in the fewest nodes, taking the emptiest nodes first.
func rackPack(st *sim.State, j *model.Job) ([]sim.Slot, bool) {
	byRack := map[string][]int{}
	var racks []string
	for ni := range st.Nodes {
		n := &st.Nodes[ni]
		if n.FreeCount == 0 || !st.NodeMatches(n.Node, j) {
			continue
		}
		if _, ok := byRack[n.Node.Rack]; !ok {
			racks = append(racks, n.Node.Rack)
		}
		byRack[n.Node.Rack] = append(byRack[n.Node.Rack], ni)
	}
	sort.Strings(racks)
	bestNodes := -1
	var bestSet []int
	consider := func(nodes []int) {
		sort.Slice(nodes, func(a, b int) bool {
			fa, fb := st.Nodes[nodes[a]].FreeCount, st.Nodes[nodes[b]].FreeCount
			if fa != fb {
				return fa > fb
			}
			return nodes[a] < nodes[b]
		})
		got := 0
		for i, ni := range nodes {
			got += st.Nodes[ni].FreeCount
			if got >= j.GPUs {
				if bestNodes < 0 || i+1 < bestNodes {
					bestNodes = i + 1
					bestSet = append([]int(nil), nodes[:i+1]...)
				}
				return
			}
		}
	}
	for _, r := range racks {
		consider(byRack[r])
	}
	if bestNodes < 0 {
		var all []int
		for _, r := range racks {
			all = append(all, byRack[r]...)
		}
		consider(all)
	}
	if bestNodes < 0 {
		return nil, false
	}
	slots := make([]sim.Slot, 0, j.GPUs)
	for _, ni := range bestSet {
		n := &st.Nodes[ni]
		for g, free := range n.Free {
			if free {
				slots = append(slots, sim.Slot{Node: ni, GPU: g})
				if len(slots) == j.GPUs {
					return slots, true
				}
			}
		}
	}
	return nil, false
}
