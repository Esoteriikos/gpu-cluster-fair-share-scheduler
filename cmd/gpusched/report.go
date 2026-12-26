package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
)

// runReport turns result files into the Markdown tables the README shows, so
// no number there is typed by hand.
func runReport(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("report needs result files, for example results/*.json")
	}
	for _, pattern := range args {
		paths, err := filepath.Glob(pattern) // Windows shells do not expand *
		if err != nil {
			return err
		}
		if len(paths) == 0 {
			return fmt.Errorf("no files match %s", pattern)
		}
		for _, p := range paths {
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			var rs []*sim.Metrics
			if err := json.Unmarshal(b, &rs); err != nil {
				return fmt.Errorf("%s: %w", p, err)
			}
			writeReport(os.Stdout, strings.TrimSuffix(filepath.Base(p), ".json"), rs)
		}
	}
	return nil
}

func writeReport(w io.Writer, name string, rs []*sim.Metrics) {
	if len(rs) == 0 {
		return
	}
	fmt.Fprintf(w, "### %s\n\n%d jobs, %d GPUs.\n\n", name, rs[0].Jobs, rs[0].GPUs)
	idle := rs[0].Settings.Idle.Enabled
	fails := rs[0].NodeFailures > 0
	fmt.Fprint(w, "| Scheduler | Wait p50 | Wait p95 | Large-job wait p95 | Large-job wait max | Delay p95 | Starved | Share spread | GPUs held | Useful | Split jobs | Preempted | GPU-hours lost |")
	if idle {
		fmt.Fprint(w, " Idle GPU-hours | Reclaims (false) | Recovered |")
	}
	if fails {
		fmt.Fprint(w, " Node failures | Runs hit | Lost to failures |")
	}
	fmt.Fprint(w, "\n|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|")
	if idle {
		fmt.Fprint(w, "--:|--:|--:|")
	}
	if fails {
		fmt.Fprint(w, "--:|--:|--:|")
	}
	fmt.Fprintln(w)
	for _, m := range rs {
		fmt.Fprintf(w, "| `%s` | %s | %s | %s | %s | %s | %d | %.3f | %.1f%% | %.1f%% | %d | %d | %.0f |",
			m.Scheduler, span(m.WaitP50Min), span(m.WaitP95Min), span(m.LargeWaitP95Min), span(m.LargeWaitMaxMin), span(m.DelayP95Min), m.Starved, m.FairnessDeviation,
			m.UtilAllocated*100, m.UtilUseful*100, m.SplitJobs, m.Preemptions, m.LostGPUHours)
		if idle {
			fmt.Fprintf(w, " %.0f | %d (%d) | %.0f |", m.IdleGPUHours, m.Reclaims, m.FalseReclaims, m.RecoveredGPUHours)
		}
		if fails {
			fmt.Fprintf(w, " %d | %d | %.0f |", m.NodeFailures, m.FailedRuns, m.FailureLostGPUHours)
		}
		fmt.Fprintln(w)
	}
	fmt.Fprintln(w)
}

// span prints minutes as minutes or, past two hours, as hours.
func span(minutes float64) string {
	if minutes >= 120 {
		return fmt.Sprintf("%.1f h", minutes/60)
	}
	return fmt.Sprintf("%.0f min", minutes)
}
