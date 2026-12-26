package ui

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/replay"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sim"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/trace"
)

func get(h http.Handler, path, host string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", path, nil)
	r.Host = host
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestServer(t *testing.T) {
	s := New(About{Trace: "toy"})
	h := s.Handler()
	const here = "127.0.0.1:8080"
	if w := get(h, "/api/run", here); w.Code != http.StatusAccepted || !strings.Contains(w.Body.String(), "toy") {
		t.Errorf("before the replay is ready: %d %s", w.Code, w.Body)
	}

	c := model.UniformCluster("toy", 1, 4, "", 2, model.Defaults{})
	c.Teams = []model.Team{{Name: "a", Quota: 4, Weight: 1}}
	jobs := []*model.Job{{ID: "x<1>", Team: "a", GPUs: 2, Duration: 600}}
	rec := replay.NewRecorder(c, 1)
	po, err := sched.Preset("fair")
	if err != nil {
		t.Fatal(err)
	}
	o := sim.DefaultOptions()
	o.Observer = rec
	m, err := sim.Run(c, &trace.Trace{Jobs: jobs}, sched.New(po), o)
	if err != nil {
		t.Fatal(err)
	}
	s.Done(replay.New(c, jobs, []string{"fair"}, []*replay.Recorder{rec}, []*sim.Metrics{m}), nil)

	for path, want := range map[string]int{
		"/": 200, "/app.js": 200, "/style.css": 200, "/api/run": 200, "/api/chunk?p=0&i=0": 200, "/api/job?i=0": 200, "/api/find?q=x": 200,
		"/api/chunk?p=1&i=0": 404, "/api/chunk?p=0&i=-1": 404, "/api/chunk?p=0&i=99": 404, "/api/chunk": 404, "/api/job?i=1": 404, "/api/job?i=x": 404, "/nothing": 404,
	} {
		if w := get(h, path, here); w.Code != want {
			t.Errorf("%s: %d, want %d", path, w.Code, want)
		}
	}
	var hits []struct {
		Job int
		ID  string
	}
	if err := json.Unmarshal(get(h, "/api/find?q=x", here).Body.Bytes(), &hits); err != nil || len(hits) != 1 || hits[0].ID != "x<1>" {
		t.Errorf("found %v, %v", hits, err)
	}

	for host, want := range map[string]int{"localhost:1": 200, "[::1]:1": 200, "127.0.0.1": 200, "evil.example": 403, "127.0.0.1.evil.example:80": 403, "192.168.1.5:8080": 403} {
		if w := get(h, "/", host); w.Code != want {
			t.Errorf("asked as %s: %d, want %d", host, w.Code, want)
		}
	}
	if csp := get(h, "/", here).Header().Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'none'") {
		t.Errorf("content security policy %q", csp)
	}

	s.Done(nil, errors.New("broken"))
	if w := get(h, "/api/run", here); w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "broken") {
		t.Errorf("after a failure: %d %s", w.Code, w.Body)
	}
}
