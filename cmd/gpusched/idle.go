package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/dcgm"
)

// runIdle watches DCGM exporters and prints GPUs that a pod holds but does
// not use. It only reads; giving the GPUs back is the operator's call.
func runIdle(args []string) error {
	fs := flag.NewFlagSet("idle", flag.ContinueOnError)
	urls := fs.String("url", "", "comma-separated exporter addresses, for example http://node-1:9400/metrics")
	interval := fs.Duration("interval", 30*time.Second, "time between scrapes")
	window := fs.Duration("window", 30*time.Minute, "how long a GPU must look idle before it is listed")
	threshold := fs.Float64("threshold", 5, "mean utilisation percent below which a GPU is idle")
	free := fs.Bool("unallocated", false, "also list idle GPUs that no pod holds")
	if err := fs.Parse(args); err != nil {
		return err
	}
	files := fs.Args()
	if (*urls == "") == (len(files) == 0) {
		fs.Usage()
		return fmt.Errorf("give either --url or saved scrapes as files, oldest first")
	}
	if *interval <= 0 {
		return fmt.Errorf("--interval must be positive")
	}
	d := &dcgm.Detector{Window: window.Seconds(), Threshold: *threshold, Interval: interval.Seconds()}
	if len(files) > 0 {
		for i, path := range files {
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			err = observe(d, f, float64(i)*interval.Seconds())
			f.Close()
			if err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
		}
		printIdle(os.Stdout, d.Idle(), *free)
		return nil
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	client := &http.Client{Timeout: 10 * time.Second}
	tick := time.NewTicker(*interval)
	defer tick.Stop()
	fmt.Printf("watching %s; a GPU is listed after %s below %.0f%%\n", *urls, *window, *threshold)
	for {
		now := time.Now()
		for _, u := range strings.Split(*urls, ",") {
			if err := scrape(client, d, strings.TrimSpace(u), float64(now.Unix())); err != nil {
				// One node being away must not stop the watch on the others.
				fmt.Fprintf(os.Stderr, "gpusched: %v\n", err)
			}
		}
		if idle := d.Idle(); len(idle) > 0 {
			fmt.Println(now.Format(time.TimeOnly))
			printIdle(os.Stdout, idle, *free)
		}
		select {
		case <-stop:
			return nil
		case <-tick.C:
		}
	}
}

func scrape(client *http.Client, d *dcgm.Detector, url string, now float64) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	return observe(d, resp.Body, now)
}

func observe(d *dcgm.Detector, r io.Reader, now float64) error {
	samples, err := dcgm.Parse(r, now)
	if err != nil {
		return err
	}
	if len(samples) == 0 {
		return fmt.Errorf("no %s in the scrape", dcgm.MetricGPUUtil)
	}
	for _, s := range samples {
		d.Observe(s)
	}
	return nil
}

func printIdle(w io.Writer, idle []dcgm.Status, free bool) {
	fmt.Fprintf(w, "%-20s %4s %6s  %-20s %s\n", "host", "gpu", "util", "namespace", "pod")
	for _, s := range idle {
		if s.Sample.Pod == "" && !free {
			continue
		}
		fmt.Fprintf(w, "%-20s %4s %5.1f%%  %-20s %s\n", s.Sample.Hostname, s.Sample.GPU, s.MeanUtil, s.Sample.Namespace, s.Sample.Pod)
	}
}
