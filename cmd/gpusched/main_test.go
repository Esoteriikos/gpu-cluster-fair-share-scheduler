package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/dcgm"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
)

// The README's quickstart on the shipped traces, cut to a few days.
func TestSimulateAndReportOnShippedTraces(t *testing.T) {
	for _, name := range []string{"philly", "pai"} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), name+".json")
			args := []string{"--quiet", "--trace", "../../traces/" + name + "-jobs.csv.gz", "--cluster", "../../traces/" + name + "-cluster.json", "--days", "1", "--out", out}
			if name == "philly" {
				args = append(args, "--from-day", "50", "--load", "0.9", "--idle")
			}
			text := capture(t, func() error { return runSimulate(args) })
			if !strings.Contains(text, "drf-topo-backfill-preempt") {
				t.Errorf("summary lacks a scheduler:\n%s", text)
			}
			table := capture(t, func() error { return runReport([]string{out}) })
			if strings.Count(table, "\n| `") != len(sched.PresetNames()) {
				t.Errorf("report should have a row per scheduler:\n%s", table)
			}
		})
	}
}

func TestIdleNeedsRecordedStretches(t *testing.T) {
	err := runSimulate([]string{"--trace", "../../traces/pai-jobs.csv.gz", "--cluster", "../../traces/pai-cluster.json", "--max-jobs", "10", "--idle"})
	if err == nil || !strings.Contains(err.Error(), "no recorded idle") {
		t.Fatalf("err = %v", err)
	}
}

func TestIdleFromExporter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dcgm.Write(w, []dcgm.Sample{
			{Hostname: "n1", GPU: "0", Namespace: "team-a", Pod: "notebook", Util: 0},
			{Hostname: "n1", GPU: "1", Namespace: "team-a", Pod: "train", Util: 98},
			{Hostname: "n1", GPU: "2", Util: 0},
		})
	}))
	defer srv.Close()
	d := &dcgm.Detector{Window: 60, Threshold: 5, Interval: 30}
	for i := 0; i < 2; i++ {
		if err := scrape(srv.Client(), d, srv.URL, float64(30*i)); err != nil {
			t.Fatal(err)
		}
	}
	var b bytes.Buffer
	printIdle(&b, d.Idle(), false)
	if got := b.String(); !strings.Contains(got, "notebook") || strings.Contains(got, "train") || strings.Count(got, "\n") != 2 {
		t.Errorf("want only the notebook pod:\n%s", got)
	}
}

func capture(t *testing.T, f func() error) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	done := make(chan string)
	go func() { b, _ := io.ReadAll(r); done <- string(b) }()
	err = f()
	w.Close()
	os.Stdout = old
	text := <-done
	if err != nil {
		t.Fatal(err)
	}
	return text
}
