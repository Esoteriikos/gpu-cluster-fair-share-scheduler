// Package ui serves a page that plays recorded scheduler runs side by side.
// Everything it needs is compiled in.
package ui

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/replay"
)

//go:embed web
var files embed.FS

// About describes the replay in words, for the head of the page.
type About struct {
	Trace   string  `json:"trace"`   // such as "philly-jobs.csv.gz"
	FromDay float64 `json:"fromDay"` // day of the trace on which the replay starts
	Load    float64 `json:"load"`    // demand as a share of capacity, or 0
}

// Server answers for one replay. It can be asked before the replay is ready.
type Server struct {
	about About
	mu    sync.RWMutex
	data  *replay.Data
	err   error
}

// New returns a server that has nothing to show yet.
func New(about About) *Server { return &Server{about: about} }

// Done hands over the finished replay, or the reason there is none.
func (s *Server) Done(d *replay.Data, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data, s.err = d, err
}

// Handler serves the page and its data.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	web, err := fs.Sub(files, "web")
	if err != nil {
		panic(err)
	}
	mux.Handle("GET /", http.FileServerFS(web))
	mux.HandleFunc("GET /api/run", s.ready(s.run))
	mux.HandleFunc("GET /api/chunk", s.ready(s.chunk))
	mux.HandleFunc("GET /api/job", s.ready(s.job))
	mux.HandleFunc("GET /api/find", s.ready(s.find))
	return local(mux)
}

// local turns away requests that were not made to this machine by name, which
// stops other web sites from reaching the page through a name of their own.
func local(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		host = strings.Trim(host, "[]")
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			http.Error(w, "this page is only served to this machine", http.StatusForbidden)
			return
		}
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) ready(f func(d *replay.Data, r *http.Request) (any, int)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.RLock()
		d, err := s.data, s.err
		s.mu.RUnlock()
		switch {
		case err != nil:
			reply(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		case d == nil:
			reply(w, http.StatusAccepted, map[string]any{"about": s.about})
		default:
			v, code := f(d, r)
			reply(w, code, v)
		}
	}
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// The client may have gone; there is nobody left to tell.
	_ = json.NewEncoder(w).Encode(v)
}

func missing(what string) (any, int) {
	return map[string]string{"error": what}, http.StatusNotFound
}

type nodeInfo struct {
	ID   string `json:"id"`
	GPUs int    `json:"gpus"`
	Type string `json:"type,omitempty"`
	Rack string `json:"rack,omitempty"`
}

type teamInfo struct {
	Name  string `json:"name"`
	Quota int    `json:"quota"`
}

type policyInfo struct {
	Name     string        `json:"name"`
	WaitP50  float64       `json:"waitP50"` // seconds
	WaitP95  float64       `json:"waitP95"`
	Series   replay.Series `json:"series"`
	NeverRan int           `json:"neverRan"`
}

func (s *Server) run(d *replay.Data, _ *http.Request) (any, int) {
	nodes := make([]nodeInfo, 0, len(d.Cluster.Nodes))
	for _, n := range d.Cluster.Nodes {
		nodes = append(nodes, nodeInfo{n.ID, n.GPUs, n.GPUType, n.Rack})
	}
	teams := make([]teamInfo, 0, len(d.Cluster.Teams))
	for _, t := range d.Cluster.Teams {
		teams = append(teams, teamInfo{t.Name, t.Quota})
	}
	var ps []policyInfo
	for _, p := range d.Policies {
		ps = append(ps, policyInfo{p.Name, p.Metrics.WaitP50Min * 60, p.Metrics.WaitP95Min * 60, p.Series, p.Metrics.NeverStarted})
	}
	last := d.From
	if n := len(d.Jobs); n > 0 {
		last = d.Jobs[n-1].Submit
	}
	return map[string]any{
		"about": s.about, "from": d.From, "to": d.To, "lastSubmit": last, "step": d.Step, "chunks": d.Chunks(),
		"jobs": len(d.Jobs), "nodes": nodes, "teams": teams, "policies": ps,
	}, http.StatusOK
}

func number(r *http.Request, name string, below int) (int, bool) {
	n, err := strconv.Atoi(r.URL.Query().Get(name))
	return n, err == nil && n >= 0 && n < below
}

func (s *Server) chunk(d *replay.Data, r *http.Request) (any, int) {
	p, ok := number(r, "p", len(d.Policies))
	i, ok2 := number(r, "i", d.Chunks())
	if !ok || !ok2 {
		return missing("no such part of the replay")
	}
	return d.Chunk(p, i), http.StatusOK
}

func (s *Server) job(d *replay.Data, r *http.Request) (any, int) {
	i, ok := number(r, "i", len(d.Jobs))
	if !ok {
		return missing("no such job")
	}
	return d.History(i), http.StatusOK
}

func (s *Server) find(d *replay.Data, r *http.Request) (any, int) {
	type hit struct {
		Job  int    `json:"job"`
		ID   string `json:"id"`
		Team string `json:"team"`
	}
	hits := []hit{}
	if q := strings.TrimSpace(r.URL.Query().Get("q")); q != "" {
		for _, i := range d.Find(q, 20) {
			hits = append(hits, hit{i, d.Jobs[i].ID, d.Jobs[i].Team})
		}
	}
	return hits, http.StatusOK
}
