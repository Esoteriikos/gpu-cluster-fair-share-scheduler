package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/replay"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/ui"
)

// runUI replays a trace under two policies and serves a page that plays them
// side by side. Without flags it shows the replay in the README.
func runUI(args []string) error {
	fs := flag.NewFlagSet("ui", flag.ContinueOnError)
	f := addReplayFlags(fs)
	for name, value := range map[string]string{
		"trace": "traces/philly-jobs.csv.gz", "cluster": "traces/philly-cluster.json", "from-day": "42", "days": "49", "load": "0.8", "scheduler": "fifo,fair",
	} {
		if err := fs.Set(name, value); err != nil {
			return err
		}
		fs.Lookup(name).DefValue = value
	}
	port := fs.Int("port", 8080, "port on 127.0.0.1")
	if err := fs.Parse(args); err != nil {
		return err
	}
	sc, err := f.read()
	if err != nil {
		return err
	}
	if len(sc.policies) != 2 {
		return fmt.Errorf("the page compares two schedulers, for example --scheduler fifo,fair; got %d", len(sc.policies))
	}
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(*port)))
	if err != nil {
		return err
	}
	srv := ui.New(ui.About{Trace: filepath.Base(*f.tracePath), FromDay: *f.fromDay, Load: *f.load})
	go func() {
		started := time.Now()
		d, err := recordRuns(sc)
		srv.Done(d, err)
		if err != nil {
			fmt.Println("the replay failed:", err)
			return
		}
		fmt.Printf("%d jobs on %d GPUs replayed in %s\n", len(d.Jobs), d.Cluster.TotalGPUs(), time.Since(started).Round(time.Millisecond))
	}()
	fmt.Printf("open http://%s\n", ln.Addr())
	server := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	return server.Serve(ln)
}

// recordRuns runs every policy of a scenario with a recorder attached.
func recordRuns(sc *scenario) (*replay.Data, error) {
	n := len(sc.policies)
	recs := make([]*replay.Recorder, n)
	ms := make([]*sim.Metrics, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, p := range sc.policies {
		recs[i] = replay.NewRecorder(sc.cluster, len(sc.trace.Jobs))
		wg.Add(1)
		go func(p *sched.Policy) {
			defer wg.Done()
			o := sc.opts
			o.Observer = recs[i]
			ms[i], errs[i] = sim.Run(sc.cluster, cloneTrace(sc.trace), p, o)
		}(p)
	}
	wg.Wait()
	names := make([]string, n)
	for i, p := range sc.policies {
		if errs[i] != nil {
			return nil, fmt.Errorf("%s: %w", p.Name(), errs[i])
		}
		names[i] = p.Name()
	}
	return replay.New(sc.cluster, sc.trace.Jobs, names, recs, ms), nil
}
