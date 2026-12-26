// Package model holds the cluster, team and job types shared by the trace
// loaders, the schedulers and the simulator.
package model

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

// Resources is a point in the three-dimensional resource space the
// schedulers reason about. GPUs are whole devices; CPUs are cores; Mem is GB.
type Resources struct {
	GPU float64 `json:"gpu"`
	CPU float64 `json:"cpu"`
	Mem float64 `json:"mem_gb"`
}

// Add returns r + o.
func (r Resources) Add(o Resources) Resources {
	return Resources{GPU: r.GPU + o.GPU, CPU: r.CPU + o.CPU, Mem: r.Mem + o.Mem}
}

// Sub returns r - o.
func (r Resources) Sub(o Resources) Resources {
	return Resources{GPU: r.GPU - o.GPU, CPU: r.CPU - o.CPU, Mem: r.Mem - o.Mem}
}

// DominantShare is the largest ratio of r to cap over the three dimensions.
// Dimensions with zero capacity are skipped.
func (r Resources) DominantShare(cap Resources) float64 {
	best := 0.0
	if cap.GPU > 0 && r.GPU/cap.GPU > best {
		best = r.GPU / cap.GPU
	}
	if cap.CPU > 0 && r.CPU/cap.CPU > best {
		best = r.CPU / cap.CPU
	}
	if cap.Mem > 0 && r.Mem/cap.Mem > best {
		best = r.Mem / cap.Mem
	}
	return best
}

// Node is one server. NVLink lists the GPU indices that share a fast link,
// for example [[0,1,2,3],[4,5,6,7]] for a DGX-1 style box. A node with no
// NVLink entry is treated as one domain covering all its GPUs.
type Node struct {
	ID      string  `json:"id"`
	GPUs    int     `json:"gpus"`
	GPUType string  `json:"gpu_type,omitempty"`
	NVLink  [][]int `json:"nvlink,omitempty"`
	Rack    string  `json:"rack,omitempty"`
	CPUs    float64 `json:"cpus,omitempty"`
	MemGB   float64 `json:"mem_gb,omitempty"`
}

// Domain returns the NVLink domain index of GPU slot i, or 0 when the node
// has a single domain.
func (n *Node) Domain(i int) int {
	for d, members := range n.NVLink {
		for _, m := range members {
			if m == i {
				return d
			}
		}
	}
	return 0
}

// Team owns a guaranteed quota of GPUs and a weight for fair sharing.
// BorrowCap is the most GPUs the team may hold when it borrows idle capacity;
// zero means no cap beyond the cluster.
type Team struct {
	Name      string  `json:"name"`
	Quota     int     `json:"quota"`
	Weight    float64 `json:"weight"`
	BorrowCap int     `json:"borrow_cap,omitempty"`
}

// Job is one unit of work. Gang jobs need every GPU at once; that is the
// default and the only mode the level 1 schedulers implement.
// Durations and times are seconds. Submit is relative to the trace start.
type Job struct {
	ID      string  `json:"id"`
	Team    string  `json:"team"`
	User    string  `json:"user,omitempty"`
	GPUs    int     `json:"gpus"`
	GPUType string  `json:"gpu_type,omitempty"`
	CPU     float64 `json:"cpu,omitempty"`
	MemGB   float64 `json:"mem_gb,omitempty"`
	// PodGPUs is the size of the pieces a job comes in: a job of four 2-GPU
	// pods can only take GPUs of a node in twos. Zero means one.
	PodGPUs    int     `json:"pod_gpus,omitempty"`
	Priority   int     `json:"priority"`
	Submit     float64 `json:"submit_s"`
	Duration   float64 `json:"duration_s"`
	Estimate   float64 `json:"estimate_s"`
	Gang       bool    `json:"gang"`
	Status     string  `json:"status,omitempty"`
	TraceNodes int     `json:"trace_nodes,omitempty"`
	TraceWait  float64 `json:"trace_wait_s,omitempty"`
	// Idle lists the stretches of the run, as offsets from its start, in
	// which every GPU the job held was recorded as unused. Sorted, disjoint.
	Idle []Span `json:"idle,omitempty"`
	// Seq numbers the jobs of a trace while a run is observed.
	Seq         int `json:"-"`
	preemptions int
	starved     bool
}

// Span is a stretch of a job's run: offset from the run's start and length,
// both in seconds.
type Span struct {
	Start float64 `json:"start_s"`
	Len   float64 `json:"len_s"`
}

// IdleAt returns the idle span covering offset off, if any.
func (j *Job) IdleAt(off float64) (Span, bool) {
	i := sort.Search(len(j.Idle), func(i int) bool { return j.Idle[i].Start+j.Idle[i].Len > off })
	if i < len(j.Idle) && j.Idle[i].Start <= off {
		return j.Idle[i], true
	}
	return Span{}, false
}

// Request is the job's resource vector, filling CPU and memory from the
// cluster defaults when the trace gave none.
func (j *Job) Request(d Defaults) Resources {
	r := Resources{GPU: float64(j.GPUs), CPU: j.CPU, Mem: j.MemGB}
	if r.CPU == 0 {
		r.CPU = float64(j.GPUs) * d.CPUPerGPU
	}
	if r.Mem == 0 {
		r.Mem = float64(j.GPUs) * d.MemGBPerGPU
	}
	return r
}

// Preemptions counts how often the job has been preempted so far.
func (j *Job) Preemptions() int { return j.preemptions }

// MarkStarved flags the job as starved and reports whether it was not before.
func (j *Job) MarkStarved() bool {
	was := j.starved
	j.starved = true
	return !was
}

// SetPreemptions sets the count for a job whose history is kept elsewhere.
func (j *Job) SetPreemptions(n int) { j.preemptions = n }

// AddPreemption records one preemption.
func (j *Job) AddPreemption() { j.preemptions++ }

// Defaults fill in what a trace does not record.
type Defaults struct {
	CPUPerGPU   float64 `json:"cpu_per_gpu"`
	MemGBPerGPU float64 `json:"mem_gb_per_gpu"`
}

// Cluster is the static description the simulator and schedulers run against.
type Cluster struct {
	Name     string   `json:"name"`
	Source   string   `json:"source,omitempty"`
	Nodes    []Node   `json:"nodes"`
	Teams    []Team   `json:"teams"`
	Defaults Defaults `json:"defaults"`
}

// Capacity sums the nodes.
func (c *Cluster) Capacity() Resources {
	var r Resources
	for i := range c.Nodes {
		n := &c.Nodes[i]
		r.GPU += float64(n.GPUs)
		r.CPU += n.CPUs
		r.Mem += n.MemGB
	}
	return r
}

// TotalGPUs is the GPU count across all nodes.
func (c *Cluster) TotalGPUs() int {
	t := 0
	for _, n := range c.Nodes {
		t += n.GPUs
	}
	return t
}

// TeamByName finds a team, or nil.
func (c *Cluster) TeamByName(name string) *Team {
	for i := range c.Teams {
		if c.Teams[i].Name == name {
			return &c.Teams[i]
		}
	}
	return nil
}

// Validate checks the cluster is usable: positive GPU counts, unique node
// ids, NVLink domains inside the node, teams with positive weights.
func (c *Cluster) Validate() error {
	if len(c.Nodes) == 0 {
		return fmt.Errorf("cluster has no nodes")
	}
	seen := map[string]bool{}
	for i := range c.Nodes {
		n := &c.Nodes[i]
		if n.ID == "" {
			return fmt.Errorf("node %d has no id", i)
		}
		if seen[n.ID] {
			return fmt.Errorf("duplicate node id %q", n.ID)
		}
		seen[n.ID] = true
		if n.GPUs <= 0 {
			return fmt.Errorf("node %s has %d GPUs", n.ID, n.GPUs)
		}
		for d, members := range n.NVLink {
			for _, m := range members {
				if m < 0 || m >= n.GPUs {
					return fmt.Errorf("node %s nvlink domain %d names GPU %d outside 0..%d", n.ID, d, m, n.GPUs-1)
				}
			}
		}
	}
	names := map[string]bool{}
	for _, t := range c.Teams {
		if t.Name == "" {
			return fmt.Errorf("team with empty name")
		}
		if names[t.Name] {
			return fmt.Errorf("duplicate team %q", t.Name)
		}
		names[t.Name] = true
		if t.Weight <= 0 {
			return fmt.Errorf("team %s has weight %v, must be positive", t.Name, t.Weight)
		}
		if t.Quota < 0 {
			return fmt.Errorf("team %s has negative quota", t.Name)
		}
	}
	return nil
}

// LoadCluster reads a cluster JSON file.
func LoadCluster(path string) (*Cluster, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Cluster
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if c.Defaults.CPUPerGPU == 0 {
		c.Defaults.CPUPerGPU = 4
	}
	if c.Defaults.MemGBPerGPU == 0 {
		c.Defaults.MemGBPerGPU = 32
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

// Save writes the cluster as indented JSON.
func (c *Cluster) Save(path string) error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// UniformCluster builds nodes of equal size with two NVLink domains per
// 8-GPU node, racks of rackSize nodes, and CPU and memory from defaults.
func UniformCluster(name string, nodes, gpusPerNode int, gpuType string, rackSize int, d Defaults) *Cluster {
	if d.CPUPerGPU == 0 {
		d.CPUPerGPU = 4
	}
	if d.MemGBPerGPU == 0 {
		d.MemGBPerGPU = 32
	}
	c := &Cluster{Name: name, Defaults: d}
	for i := 0; i < nodes; i++ {
		n := Node{
			ID:      fmt.Sprintf("n%03d", i),
			GPUs:    gpusPerNode,
			GPUType: gpuType,
			Rack:    fmt.Sprintf("r%02d", i/rackSize),
			CPUs:    float64(gpusPerNode) * d.CPUPerGPU * 1.5,
			MemGB:   float64(gpusPerNode) * d.MemGBPerGPU * 1.5,
		}
		n.NVLink = DefaultNVLink(gpusPerNode)
		c.Nodes = append(c.Nodes, n)
	}
	return c
}

// DefaultNVLink splits an 8-GPU node into two 4-GPU domains and leaves
// smaller nodes as one domain. This matches DGX-1 era boxes and is the
// assumption used when a trace gives no topology.
func DefaultNVLink(gpus int) [][]int {
	if gpus < 8 {
		all := make([]int, gpus)
		for i := range all {
			all[i] = i
		}
		return [][]int{all}
	}
	var doms [][]int
	for start := 0; start < gpus; start += 4 {
		var d []int
		for i := start; i < start+4 && i < gpus; i++ {
			d = append(d, i)
		}
		doms = append(doms, d)
	}
	return doms
}

// SetTeamsFromDemand sets team quotas in proportion to each team's share of
// demand (a map of team name to GPU-seconds), rounded so the quotas sum to the
// cluster's GPU count. Weights equal the quota share. largest is each team's
// biggest single job: a quota is never set below it, because a hard quota
// smaller than a job would keep that job waiting forever.
func (c *Cluster) SetTeamsFromDemand(demand map[string]float64, largest map[string]int) {
	names := make([]string, 0, len(demand))
	total := 0.0
	for n, d := range demand {
		names = append(names, n)
		total += d
	}
	sort.Strings(names)
	cap := c.TotalGPUs()
	c.Teams = c.Teams[:0]
	assigned := 0
	for _, n := range names {
		share := demand[n] / total
		q := int(share*float64(cap) + 0.5)
		if q < 1 {
			q = 1
		}
		if q < largest[n] {
			q = largest[n]
		}
		assigned += q
		c.Teams = append(c.Teams, Team{Name: n, Quota: q, Weight: share})
	}
	// Make the quotas sum to capacity by moving one GPU at a time to or from
	// the team furthest above its largest job.
	for len(c.Teams) > 0 && assigned != cap {
		best, slack := -1, 0
		for i := range c.Teams {
			if s := c.Teams[i].Quota - largest[c.Teams[i].Name]; best < 0 || s > slack {
				best, slack = i, s
			}
		}
		if assigned < cap {
			c.Teams[best].Quota++
			assigned++
			continue
		}
		if slack <= 0 || c.Teams[best].Quota <= 1 {
			break // the largest jobs alone exceed the cluster; leave quotas over capacity
		}
		c.Teams[best].Quota--
		assigned--
	}
	// Weights as quota shares, so they are consistent with the rounded quotas.
	for i := range c.Teams {
		c.Teams[i].Weight = float64(c.Teams[i].Quota) / float64(cap)
	}
}

// Repeat returns a cluster with every node n times, in racks of their own.
// Teams are not copied: quotas have to be derived again.
func (c *Cluster) Repeat(n int) *Cluster {
	out := &Cluster{Name: c.Name, Source: c.Source, Defaults: c.Defaults}
	for i := range n {
		for _, node := range c.Nodes {
			node.ID = fmt.Sprintf("%s.%d", node.ID, i)
			node.Rack = fmt.Sprintf("%s.%d", node.Rack, i)
			out.Nodes = append(out.Nodes, node)
		}
	}
	return out
}

// Shrink returns a copy of the cluster with about gpus GPUs, dropping nodes
// from the end of each GPU type's list in proportion, so the mix of node
// types is kept and the racks that remain stay whole. Teams are not copied:
// quotas have to be derived again for the new size.
func (c *Cluster) Shrink(gpus int) *Cluster {
	total := c.TotalGPUs()
	if gpus >= total {
		cp := *c
		cp.Teams = nil
		return &cp
	}
	have := map[string]int{}
	for _, n := range c.Nodes {
		have[n.GPUType] += n.GPUs
	}
	out := &Cluster{Name: c.Name, Source: c.Source, Defaults: c.Defaults}
	kept := map[string]int{}
	for _, n := range c.Nodes {
		if want := float64(have[n.GPUType]) * float64(gpus) / float64(total); float64(kept[n.GPUType]) < want {
			kept[n.GPUType] += n.GPUs
			out.Nodes = append(out.Nodes, n)
		}
	}
	return out
}
