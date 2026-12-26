package model

import (
	"math"
	"path/filepath"
	"testing"
)

func TestDominantShare(t *testing.T) {
	cap := Resources{GPU: 100, CPU: 1000, Mem: 10000}
	r := Resources{GPU: 10, CPU: 500, Mem: 100}
	if got := r.DominantShare(cap); math.Abs(got-0.5) > 1e-9 {
		t.Fatalf("dominant share = %v, want 0.5 (CPU)", got)
	}
	if got := r.DominantShare(Resources{GPU: 100}); math.Abs(got-0.1) > 1e-9 {
		t.Fatalf("dominant share with GPU-only capacity = %v, want 0.1", got)
	}
}

func TestDefaultNVLink(t *testing.T) {
	d := DefaultNVLink(8)
	if len(d) != 2 || len(d[0]) != 4 || d[1][0] != 4 {
		t.Fatalf("8-GPU node domains = %v", d)
	}
	n := Node{GPUs: 8, NVLink: d}
	if n.Domain(5) != 1 || n.Domain(2) != 0 {
		t.Fatalf("domain lookup wrong: %d %d", n.Domain(5), n.Domain(2))
	}
	if got := DefaultNVLink(4); len(got) != 1 || len(got[0]) != 4 {
		t.Fatalf("4-GPU node domains = %v", got)
	}
}

func TestSetTeamsFromDemandSumsToCapacity(t *testing.T) {
	c := UniformCluster("t", 10, 8, "A100", 4, Defaults{})
	c.SetTeamsFromDemand(map[string]float64{"a": 1, "b": 1, "c": 1}, nil)
	sum := 0
	for _, tm := range c.Teams {
		sum += tm.Quota
		if tm.Weight <= 0 {
			t.Fatalf("team %s weight %v", tm.Name, tm.Weight)
		}
	}
	if sum != 80 {
		t.Fatalf("quotas sum to %d, want 80", sum)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	c := UniformCluster("rt", 2, 8, "V100", 2, Defaults{CPUPerGPU: 6, MemGBPerGPU: 48})
	c.Teams = []Team{{Name: "x", Quota: 8, Weight: 0.5}, {Name: "y", Quota: 8, Weight: 0.5}}
	p := filepath.Join(t.TempDir(), "c.json")
	if err := c.Save(p); err != nil {
		t.Fatal(err)
	}
	got, err := LoadCluster(p)
	if err != nil {
		t.Fatal(err)
	}
	if got.TotalGPUs() != 16 || len(got.Teams) != 2 || got.Defaults.CPUPerGPU != 6 {
		t.Fatalf("round trip lost data: %+v", got)
	}
}

func TestValidateRejectsBadTopology(t *testing.T) {
	c := &Cluster{Nodes: []Node{{ID: "n", GPUs: 4, NVLink: [][]int{{0, 1, 2, 7}}}}}
	if err := c.Validate(); err == nil {
		t.Fatal("expected error for NVLink member outside node")
	}
	c = &Cluster{Nodes: []Node{{ID: "n", GPUs: 4}}, Teams: []Team{{Name: "t", Weight: 0}}}
	if err := c.Validate(); err == nil {
		t.Fatal("expected error for zero weight")
	}
}

func TestQuotaNeverBelowLargestJob(t *testing.T) {
	c := UniformCluster("t", 10, 8, "", 4, Defaults{})
	c.SetTeamsFromDemand(map[string]float64{"big": 999, "small": 1}, map[string]int{"big": 32, "small": 16})
	if c.Teams[0].Quota != 64 || c.Teams[1].Quota != 16 {
		t.Fatalf("quotas %+v, want big=64 small=16", c.Teams)
	}
}

func TestIdleAt(t *testing.T) {
	j := Job{Idle: []Span{{Start: 10, Len: 5}, {Start: 30, Len: 10}}}
	for off, want := range map[float64]bool{9: false, 10: true, 14.9: true, 15: false, 30: true, 40: false} {
		if _, got := j.IdleAt(off); got != want {
			t.Errorf("IdleAt(%v) = %v, want %v", off, got, want)
		}
	}
}

func TestShrinkKeepsTheTypeMix(t *testing.T) {
	c := &Cluster{}
	for i := 0; i < 20; i++ {
		c.Nodes = append(c.Nodes, Node{ID: string(rune('a' + i)), GPUs: 2, GPUType: "small"}, Node{ID: string(rune('A' + i)), GPUs: 8, GPUType: "big"})
	}
	got := c.Shrink(100) // half of 200
	by := map[string]int{}
	for _, n := range got.Nodes {
		by[n.GPUType] += n.GPUs
	}
	if by["small"] != 20 || by["big"] != 80 {
		t.Fatalf("kept %v, want small=20 big=80", by)
	}
}
