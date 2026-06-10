// logdashy backend — a streaming parser/aggregator for Traefik JSON access logs.
//
// It reads the whole log once, tails it for new lines in realtime, keeps bounded
// in-memory aggregates (global metrics, per-host stats, top URLs, recent IPs, recent
// errors, timeseries) and serves them over a small REST + SSE API for the dashboard.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		logPath = flag.String("log", defaultLog(), "path to the access log file")
		addr    = flag.String("addr", envOr("ADDR", ":8787"), "HTTP listen address")
		port    = flag.String("port", envOr("PORT", ""), "listen port (overrides -addr when set, e.g. 8787)")
		ringCap = flag.Int("ring", envInt("RING", 100000), "max records kept for table/detail/errors")
		errCap  = flag.Int("errors", envInt("ERR_RING", 500), "max recent errors kept")
		pollMs  = flag.Int("poll", envInt("POLL_MS", 500), "tail poll interval in milliseconds")
		static  = flag.String("static", envOr("STATIC_DIR", "../frontend/dist"), "optional built-frontend dir to serve (single-binary mode)")
		exclFile = flag.String("exclude-file", envOr("EXCLUDE_FILE", "exclude.json"), "JSON file persisting the excluded-hosts list")
		accessKey = flag.String("access-key", envOr("ACCESS_KEY", envOr("API_KEY", "")), "shared access key required on /api requests (empty = auth disabled)")
	)
	flag.Parse()

	listenAddr := *addr
	if *port != "" {
		listenAddr = ":" + strings.TrimPrefix(*port, ":")
	}

	auth := Auth{key: *accessKey}
	if auth.enabled() {
		log.Printf("API auth enabled (X-Access-Key header or ?access_key= on /api/*)")
	} else {
		log.Printf("API auth disabled (no ACCESS_KEY set)")
	}

	abs, _ := filepath.Abs(*logPath)
	if _, err := os.Stat(abs); err != nil {
		log.Fatalf("cannot read log file %q: %v", abs, err)
	}

	store := NewStore(*ringCap, *errCap)

	// load persisted exclude config before the first read so excluded entries never count
	exclAbs, _ := filepath.Abs(*exclFile)
	if loaded := loadExcludeFile(exclAbs); len(loaded.Hosts) > 0 || len(loaded.Paths) > 0 {
		store.SetExcluded(loaded)
		log.Printf("excluding %d host(s) + %d endpoint(s) from %s", len(loaded.Hosts), len(loaded.Paths), exclAbs)
	}

	tailer := NewTailer(abs, store, time.Duration(*pollMs)*time.Millisecond)
	tailer.onReady = func(loaded int64, dur time.Duration) {
		log.Printf("loaded %d records from %s in %s", loaded, abs, dur.Round(time.Millisecond))
		m := store.Meta()
		if m.FirstTime != nil && m.LastTime != nil {
			log.Printf("time range: %s -> %s (%d hosts)", m.FirstTime.Format(time.RFC3339), m.LastTime.Format(time.RFC3339), len(m.Hosts))
		}
	}

	stop := make(chan struct{})
	go tailer.Run(stop)

	staticAbs := ""
	if *static != "" {
		if a, err := filepath.Abs(*static); err == nil {
			if _, serr := os.Stat(a); serr == nil {
				staticAbs = a
				log.Printf("serving built frontend from %s", a)
			}
		}
	}

	// applyExclude persists the new config, then rebuilds aggregates (blocks until done).
	applyExclude := func(cfg ExcludeConfig) {
		store.SetExcluded(cfg)
		final := store.ExcludedConfig()
		saveExcludeFile(exclAbs, final)
		tailer.Rebuild()
		log.Printf("exclude updated: %d host(s), %d endpoint(s)", len(final.Hosts), len(final.Paths))
	}

	srv := &http.Server{Addr: listenAddr, Handler: NewServer(store, staticAbs, auth, applyExclude).Routes()}
	go func() {
		log.Printf("logdashy API listening on %s (tailing %s every %dms)", listenAddr, abs, *pollMs)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	log.Println("shutting down...")
	close(stop)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func defaultLog() string {
	if v := os.Getenv("LOG_PATH"); v != "" {
		return v
	}
	// default to ../access.log relative to the backend working dir
	return filepath.Join("..", "access.log")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func loadExcludeFile(path string) ExcludeConfig {
	b, err := os.ReadFile(path)
	if err != nil {
		return ExcludeConfig{}
	}
	// new object form: {"hosts":[...],"paths":[...]}
	var cfg ExcludeConfig
	if err := json.Unmarshal(b, &cfg); err == nil && (cfg.Hosts != nil || cfg.Paths != nil) {
		return cfg
	}
	// legacy form: a bare array of host names
	var hosts []string
	if err := json.Unmarshal(b, &hosts); err == nil {
		return ExcludeConfig{Hosts: hosts}
	}
	return ExcludeConfig{}
}

func saveExcludeFile(path string, cfg ExcludeConfig) {
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		log.Printf("warning: could not persist exclude file %s: %v", path, err)
	}
}
