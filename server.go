package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Server struct {
	store     *Store
	staticDir string
	auth      Auth
	// applyExclude persists the new exclude config and triggers a full rebuild; it blocks
	// until the dashboard data is consistent again.
	applyExclude func(ExcludeConfig)
}

func NewServer(store *Store, staticDir string, auth Auth, applyExclude func(ExcludeConfig)) *Server {
	return &Server{store: store, staticDir: staticDir, auth: auth, applyExclude: applyExclude}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.health)
	mux.HandleFunc("GET /api/meta", s.meta)
	mux.HandleFunc("GET /api/stats", s.stats)
	mux.HandleFunc("GET /api/hosts", s.hosts)
	mux.HandleFunc("GET /api/hosts/{host}/urls", s.hostURLs)
	mux.HandleFunc("GET /api/requests", s.requests)
	mux.HandleFunc("GET /api/requests/{id}", s.requestDetail)
	mux.HandleFunc("GET /api/errors", s.errorsList)
	mux.HandleFunc("GET /api/ips", s.ips)
	mux.HandleFunc("GET /api/exclude", s.getExclude)
	mux.HandleFunc("POST /api/exclude", s.postExclude)
	mux.HandleFunc("GET /api/stream", s.stream)
	// Optionally serve the built frontend (single-binary deployment) with SPA fallback.
	if s.staticDir != "" {
		if _, err := os.Stat(s.staticDir); err == nil {
			mux.HandleFunc("GET /", s.spa)
		}
	}
	// CORS outermost so even 401s carry CORS headers; auth gates /api/* beneath it.
	return cors(s.auth.Middleware(mux))
}

// spa serves static assets from staticDir, falling back to index.html for client routes.
func (s *Server) spa(w http.ResponseWriter, r *http.Request) {
	clean := filepath.Clean(r.URL.Path)
	p := filepath.Join(s.staticDir, clean)
	if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
		http.ServeFile(w, r, p)
		return
	}
	http.ServeFile(w, r, filepath.Join(s.staticDir, "index.html"))
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Access-Key")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{"ok": true, "time": nowFromStore(s.store)})
}

func (s *Server) meta(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.store.Meta())
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.store.Stats(parseFilter(r)))
}

func (s *Server) hosts(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.store.Hosts())
}

func (s *Server) hostURLs(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	limit := parseInt(r.URL.Query().Get("limit"), 20)
	writeJSON(w, s.store.HostURLs(host, limit))
}

func (s *Server) requests(w http.ResponseWriter, r *http.Request) {
	limit := parseInt(r.URL.Query().Get("limit"), 100)
	offset := parseInt(r.URL.Query().Get("offset"), 0)
	items, total := s.store.Requests(parseFilter(r), limit, offset)
	writeJSON(w, map[string]any{"total": total, "items": items, "limit": limit, "offset": offset})
}

func (s *Server) requestDetail(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	rec, ok := s.store.Detail(id)
	if !ok {
		http.Error(w, "not found (may have aged out of the live window)", http.StatusNotFound)
		return
	}
	writeJSON(w, rec)
}

func (s *Server) errorsList(w http.ResponseWriter, r *http.Request) {
	limit := parseInt(r.URL.Query().Get("limit"), 50)
	writeJSON(w, s.store.Errors(parseFilter(r), limit))
}

func (s *Server) ips(w http.ResponseWriter, r *http.Request) {
	limit := parseInt(r.URL.Query().Get("limit"), 50)
	writeJSON(w, s.store.IPs(parseFilter(r), limit))
}

func (s *Server) getExclude(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.store.ExcludedConfig())
}

// postExclude sets the full exclude config (hosts + endpoints), then rebuilds all
// aggregates so the response reflects the cleaned data immediately.
func (s *Server) postExclude(w http.ResponseWriter, r *http.Request) {
	var cfg ExcludeConfig
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		http.Error(w, "bad body: expected {\"hosts\":[...],\"paths\":[{\"host\":..,\"path\":..}]}", http.StatusBadRequest)
		return
	}
	if s.applyExclude != nil {
		s.applyExclude(cfg)
	}
	writeJSON(w, s.store.ExcludedConfig())
}

// stream pushes realtime updates over Server-Sent Events:
//   - event: request — one new parsed record (summary) as it is tailed
//   - event: stats   — a fresh global stats snapshot, at most once per second
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	id, ch := s.store.Subscribe()
	defer s.store.Unsubscribe(id)

	// initial stats snapshot so the live page is correct immediately
	sendEvent(w, "stats", s.store.Stats(Filter{}))
	flusher.Flush()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	dirty := false

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case rec, open := <-ch:
			if !open {
				return
			}
			summary := rec.summary()
			sendEvent(w, "request", &summary)
			flusher.Flush()
			dirty = true
		case <-ticker.C:
			if dirty {
				sendEvent(w, "stats", s.store.Stats(Filter{}))
				flusher.Flush()
				dirty = false
			} else {
				fmt.Fprint(w, ": keep-alive\n\n")
				flusher.Flush()
			}
		}
	}
}

// --- helpers ---

func parseFilter(r *http.Request) Filter {
	q := r.URL.Query()
	return Filter{
		From:   parseTimeParam(q.Get("from")),
		To:     parseTimeParam(q.Get("to")),
		Host:   q.Get("host"),
		Status: q.Get("status"),
		Method: q.Get("method"),
		Path:   q.Get("path"),
		IP:     q.Get("ip"),
		Q:      q.Get("q"),
	}
}

// parseTimeParam accepts unix milliseconds or an RFC3339 timestamp.
func parseTimeParam(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.UnixMilli(ms).UTC()
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func parseInt(s string, def int) int {
	if s == "" {
		return def
	}
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	return def
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func sendEvent(w http.ResponseWriter, event string, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
}

func nowFromStore(s *Store) string {
	m := s.Meta()
	if m.LastTime != nil {
		return m.LastTime.Format(time.RFC3339)
	}
	return ""
}
