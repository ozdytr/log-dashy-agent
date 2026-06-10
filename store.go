package main

import (
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Store holds all in-memory aggregates. Global counters are kept incrementally over
// every line ever parsed (so totals stay correct for arbitrarily large files), while a
// bounded ring buffer keeps the most recent records with full detail for the table,
// request drill-down, recent-errors and recent-IP panels.
type Store struct {
	mu sync.RWMutex

	seq     uint64
	ringCap int

	// global, all-time counters
	total       int64
	errors      int64
	success     int64
	sumDurMs    float64
	sumBytes    int64
	minMs       float64
	maxMs       float64
	firstTime   time.Time
	lastTime    time.Time
	statusCount map[int]int64
	classCount  map[string]int64
	methodCount map[string]int64

	buckets map[int64]*bucket // keyed by unix-minute, all-time timeseries
	hosts   map[string]*HostStat
	ips     map[string]*IPStat

	ring    []*Record // newest appended at the end
	byID    map[uint64]*Record
	errRing []*Record // recent errors, newest at the end
	errCap  int

	excluded      map[string]struct{} // hosts hidden from every aggregate & view
	excludedPaths map[string]struct{} // host+path endpoints hidden (keyed by pathKey)
	silent        bool                // suppress SSE fan-out during bulk (re)load

	subs   map[int]chan *Record
	subSeq int
}

type bucket struct {
	Count    int64
	Errors   int64
	SumDurMs float64
}

// URLStat aggregates one request path within a host.
type URLStat struct {
	Path     string           `json:"path"`
	Count    int64            `json:"count"`
	Errors   int64            `json:"errors"`
	SumDurMs float64          `json:"-"`
	AvgMs    float64          `json:"avgMs"`
	Methods  map[string]int64 `json:"methods"`
	LastSeen time.Time        `json:"lastSeen"`
}

// HostStat aggregates everything for one RequestHost.
type HostStat struct {
	Host     string `json:"host"`
	Count    int64  `json:"count"`
	Errors   int64  `json:"errors"`
	Success  int64  `json:"success"`
	SumDurMs float64
	RespBytes int64               `json:"respBytes"`
	ReqBytes  int64               `json:"reqBytes"`
	LastSeen  time.Time           `json:"lastSeen"`
	Status    map[int]int64       `json:"status"`
	urls      map[string]*URLStat `json:"-"`
}

// IPStat tracks one real client IP.
type IPStat struct {
	IP         string    `json:"ip"`
	EdgeIP     string    `json:"edgeIp"`
	Source     string    `json:"source"`
	Country    string    `json:"country"`
	Count      int64     `json:"count"`
	Errors     int64     `json:"errors"`
	LastSeen   time.Time `json:"lastSeen"`
	LastHost   string    `json:"lastHost"`
	LastPath   string    `json:"lastPath"`
	LastStatus int       `json:"lastStatus"`
	LastUA     string    `json:"lastUa"`
}

func NewStore(ringCap, errCap int) *Store {
	return &Store{
		ringCap:     ringCap,
		errCap:      errCap,
		statusCount: map[int]int64{},
		classCount:  map[string]int64{},
		methodCount: map[string]int64{},
		buckets:     map[int64]*bucket{},
		hosts:       map[string]*HostStat{},
		ips:         map[string]*IPStat{},
		ring:        make([]*Record, 0, ringCap),
		byID:        map[uint64]*Record{},
		errRing:       make([]*Record, 0, errCap),
		excluded:      map[string]struct{}{},
		excludedPaths: map[string]struct{}{},
		subs:          map[int]chan *Record{},
	}
}

// PathRule identifies one endpoint (host + request path) to hide.
type PathRule struct {
	Host string `json:"host"`
	Path string `json:"path"`
}

// ExcludeConfig is the full exclusion state: whole hosts and individual endpoints.
type ExcludeConfig struct {
	Hosts []string   `json:"hosts"`
	Paths []PathRule `json:"paths"`
}

const pathSep = "\x1f"

func pathKey(host, path string) string { return host + pathSep + path }

// SetExcluded replaces both the excluded-hosts and excluded-paths sets. Call Reset +
// replay afterwards (via the tailer's Rebuild) so already-ingested aggregates reflect it.
func (s *Store) SetExcluded(cfg ExcludeConfig) {
	hosts := make(map[string]struct{}, len(cfg.Hosts))
	for _, h := range cfg.Hosts {
		if h = strings.TrimSpace(h); h != "" {
			hosts[h] = struct{}{}
		}
	}
	paths := make(map[string]struct{}, len(cfg.Paths))
	for _, p := range cfg.Paths {
		h, pp := strings.TrimSpace(p.Host), strings.TrimSpace(p.Path)
		if h != "" && pp != "" {
			paths[pathKey(h, pp)] = struct{}{}
		}
	}
	s.mu.Lock()
	s.excluded = hosts
	s.excludedPaths = paths
	s.mu.Unlock()
}

// ExcludedConfig returns the current exclusion state (sorted) for the API & persistence.
func (s *Store) ExcludedConfig() ExcludeConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.excludedConfigLocked()
}

func (s *Store) excludedConfigLocked() ExcludeConfig {
	hosts := make([]string, 0, len(s.excluded))
	for h := range s.excluded {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	paths := make([]PathRule, 0, len(s.excludedPaths))
	for k := range s.excludedPaths {
		if i := strings.Index(k, pathSep); i >= 0 {
			paths = append(paths, PathRule{Host: k[:i], Path: k[i+len(pathSep):]})
		}
	}
	sort.Slice(paths, func(i, j int) bool {
		if paths[i].Host != paths[j].Host {
			return paths[i].Host < paths[j].Host
		}
		return paths[i].Path < paths[j].Path
	})
	return ExcludeConfig{Hosts: hosts, Paths: paths}
}

// SetSilent toggles SSE fan-out suppression (used while bulk-loading / rebuilding).
func (s *Store) SetSilent(v bool) {
	s.mu.Lock()
	s.silent = v
	s.mu.Unlock()
}

// Reset clears every aggregate so the log can be replayed from scratch. The exclude
// set and active subscribers are preserved.
func (s *Store) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq = 0
	s.total, s.errors, s.success = 0, 0, 0
	s.sumDurMs, s.sumBytes = 0, 0
	s.minMs, s.maxMs = 0, 0
	s.firstTime, s.lastTime = time.Time{}, time.Time{}
	s.statusCount = map[int]int64{}
	s.classCount = map[string]int64{}
	s.methodCount = map[string]int64{}
	s.buckets = map[int64]*bucket{}
	s.hosts = map[string]*HostStat{}
	s.ips = map[string]*IPStat{}
	s.ring = make([]*Record, 0, s.ringCap)
	s.byID = map[uint64]*Record{}
	s.errRing = make([]*Record, 0, s.errCap)
}

// Add ingests one parsed record, updating every aggregate, and notifies subscribers.
func (s *Store) Add(r *Record) {
	s.mu.Lock()
	if _, hidden := s.excluded[r.Host]; hidden {
		s.mu.Unlock()
		return // excluded host: treat as if the line never existed
	}
	if _, hidden := s.excludedPaths[pathKey(r.Host, r.Path)]; hidden {
		s.mu.Unlock()
		return // excluded endpoint (host + path)
	}
	s.seq++
	r.ID = s.seq

	s.total++
	s.sumDurMs += r.DurationMs
	s.sumBytes += r.RespBytes
	if isError(r.Status) {
		s.errors++
	}
	if isSuccess(r.Status) {
		s.success++
	}
	if s.total == 1 || r.DurationMs < s.minMs {
		s.minMs = r.DurationMs
	}
	if r.DurationMs > s.maxMs {
		s.maxMs = r.DurationMs
	}
	if !r.Time.IsZero() {
		if s.firstTime.IsZero() || r.Time.Before(s.firstTime) {
			s.firstTime = r.Time
		}
		if r.Time.After(s.lastTime) {
			s.lastTime = r.Time
		}
	}
	s.statusCount[r.Status]++
	s.classCount[r.Class]++
	if r.Method != "" {
		s.methodCount[r.Method]++
	}

	// minute bucket
	if !r.Time.IsZero() {
		key := r.Time.Unix() / 60 * 60
		b := s.buckets[key]
		if b == nil {
			b = &bucket{}
			s.buckets[key] = b
		}
		b.Count++
		b.SumDurMs += r.DurationMs
		if isError(r.Status) {
			b.Errors++
		}
	}

	// per-host
	h := s.hosts[r.Host]
	if h == nil {
		h = &HostStat{Host: r.Host, Status: map[int]int64{}, urls: map[string]*URLStat{}}
		s.hosts[r.Host] = h
	}
	h.Count++
	h.SumDurMs += r.DurationMs
	h.RespBytes += r.RespBytes
	h.ReqBytes += r.ReqBytes
	h.Status[r.Status]++
	if r.Time.After(h.LastSeen) {
		h.LastSeen = r.Time
	}
	if isError(r.Status) {
		h.Errors++
	}
	if isSuccess(r.Status) {
		h.Success++
	}
	u := h.urls[r.Path]
	if u == nil {
		u = &URLStat{Path: r.Path, Methods: map[string]int64{}}
		h.urls[r.Path] = u
	}
	u.Count++
	u.SumDurMs += r.DurationMs
	u.Methods[r.Method]++
	if isError(r.Status) {
		u.Errors++
	}
	if r.Time.After(u.LastSeen) {
		u.LastSeen = r.Time
	}

	// per-IP (keyed by resolved real IP)
	ip := s.ips[r.RealIP]
	if ip == nil {
		ip = &IPStat{IP: r.RealIP}
		s.ips[r.RealIP] = ip
	}
	ip.Count++
	ip.EdgeIP = r.EdgeIP
	ip.Source = r.RealIPSource
	if r.Country != "" {
		ip.Country = r.Country
	}
	if isError(r.Status) {
		ip.Errors++
	}
	if !r.Time.Before(ip.LastSeen) {
		ip.LastSeen = r.Time
		ip.LastHost = r.Host
		ip.LastPath = r.Path
		ip.LastStatus = r.Status
		ip.LastUA = r.UserAgent
	}

	// ring buffer (bounded full-detail history)
	if len(s.ring) >= s.ringCap {
		old := s.ring[0]
		s.ring = s.ring[1:]
		delete(s.byID, old.ID)
	}
	s.ring = append(s.ring, r)
	s.byID[r.ID] = r

	// recent errors ring
	if isError(r.Status) {
		if len(s.errRing) >= s.errCap {
			s.errRing = s.errRing[1:]
		}
		s.errRing = append(s.errRing, r)
	}

	// fan-out to SSE subscribers (non-blocking; suppressed during bulk reloads)
	if !s.silent {
		for _, ch := range s.subs {
			select {
			case ch <- r:
			default:
			}
		}
	}
	s.mu.Unlock()
}

// --- subscriptions ---

func (s *Store) Subscribe() (int, chan *Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subSeq++
	id := s.subSeq
	ch := make(chan *Record, 256)
	s.subs[id] = ch
	return id, ch
}

func (s *Store) Unsubscribe(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ch, ok := s.subs[id]; ok {
		delete(s.subs, id)
		close(ch)
	}
}

// --- query filter ---

type Filter struct {
	From   time.Time
	To     time.Time
	Host   string
	Status string // exact code, "2xx".."5xx", "error", "success"
	Method string
	Path   string // substring
	IP     string // substring (matches real or edge)
	Q      string // free-text substring across host/path/ip/ua
}

func (f Filter) empty() bool {
	return f.From.IsZero() && f.To.IsZero() && f.Host == "" && f.Status == "" &&
		f.Method == "" && f.Path == "" && f.IP == "" && f.Q == ""
}

func (f Filter) match(r *Record) bool {
	if !f.From.IsZero() && r.Time.Before(f.From) {
		return false
	}
	if !f.To.IsZero() && r.Time.After(f.To) {
		return false
	}
	if f.Host != "" && !strings.EqualFold(r.Host, f.Host) {
		return false
	}
	if f.Method != "" && !strings.EqualFold(r.Method, f.Method) {
		return false
	}
	if !statusMatches(f.Status, r.Status) {
		return false
	}
	if f.Path != "" && !strings.Contains(strings.ToLower(r.Path), strings.ToLower(f.Path)) {
		return false
	}
	if f.IP != "" && !strings.Contains(r.RealIP, f.IP) && !strings.Contains(r.EdgeIP, f.IP) {
		return false
	}
	if f.Q != "" {
		if strings.ContainsAny(f.Q, "*?") {
			// wildcard search against the full URI (host + path[?query])
			if !globMatch(strings.ToLower(f.Q), strings.ToLower(fullURI(r))) {
				return false
			}
		} else {
			// plain substring across full URI, IPs and user-agent
			q := strings.ToLower(f.Q)
			if !strings.Contains(strings.ToLower(fullURI(r)), q) &&
				!strings.Contains(strings.ToLower(r.RealIP), q) &&
				!strings.Contains(strings.ToLower(r.EdgeIP), q) &&
				!strings.Contains(strings.ToLower(r.UserAgent), q) {
				return false
			}
		}
	}
	return true
}

// fullURI is the searchable representation of a request: host + path (+ ?query).
func fullURI(r *Record) string {
	u := r.Host + r.Path
	if r.Query != "" {
		u += "?" + r.Query
	}
	return u
}

// globMatch reports whether s matches the glob pattern p, where '*' matches any run of
// characters (including '/') and '?' matches exactly one. The match is anchored (the
// whole string must match), so "host.com/api/*" matches a prefix and "*healthz*"
// matches a substring. Inputs are expected to be lower-cased by the caller.
func globMatch(p, s string) bool {
	pi, si := 0, 0
	star, ss := -1, 0
	for si < len(s) {
		if pi < len(p) && (p[pi] == '?' || p[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(p) && p[pi] == '*' {
			star = pi
			ss = si
			pi++
		} else if star != -1 {
			pi = star + 1
			ss++
			si = ss
		} else {
			return false
		}
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}

func statusMatches(filter string, status int) bool {
	switch filter {
	case "":
		return true
	case "error", "err":
		return isError(status)
	case "success", "ok":
		return isSuccess(status)
	case "2xx", "3xx", "4xx", "5xx":
		return statusClass(status) == filter
	default:
		if code, err := strconv.Atoi(filter); err == nil {
			return status == code
		}
		return true
	}
}

// --- responses ---

type StatsResponse struct {
	Total       int64            `json:"total"`
	Errors      int64            `json:"errors"`
	Success     int64            `json:"success"`
	SuccessRate float64          `json:"successRate"`
	ErrorRate   float64          `json:"errorRate"`
	AvgMs       float64          `json:"avgMs"`
	P50Ms       float64          `json:"p50Ms"`
	P95Ms       float64          `json:"p95Ms"`
	P99Ms       float64          `json:"p99Ms"`
	MaxMs       float64          `json:"maxMs"`
	TotalBytes  int64            `json:"totalBytes"`
	Rpm         float64          `json:"rpm"`
	StatusDist  map[string]int64 `json:"statusDist"`  // by exact code (string keys)
	ClassDist   map[string]int64 `json:"classDist"`   // 2xx/3xx/4xx/5xx/err
	MethodDist  map[string]int64 `json:"methodDist"`
	Series      []SeriesPoint    `json:"series"`
	HostCount   int              `json:"hostCount"`
	Filtered    bool             `json:"filtered"`
	FirstTime   *time.Time       `json:"firstTime,omitempty"`
	LastTime    *time.Time       `json:"lastTime,omitempty"`
}

type SeriesPoint struct {
	T      int64   `json:"t"` // unix ms, bucket start
	Count  int64   `json:"count"`
	Errors int64   `json:"errors"`
	AvgMs  float64 `json:"avgMs"`
}

// Stats returns the headline dashboard metrics. With no filter it uses the all-time
// incremental counters (correct for the entire file); with any filter it recomputes
// from the in-memory ring window.
func (s *Store) Stats(f Filter) StatsResponse {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if f.empty() {
		resp := StatsResponse{
			Total:      s.total,
			Errors:     s.errors,
			Success:    s.success,
			MaxMs:      s.maxMs,
			TotalBytes: s.sumBytes,
			StatusDist: codesToStrings(s.statusCount),
			ClassDist:  cloneStr(s.classCount),
			MethodDist: cloneStr(s.methodCount),
			HostCount:  len(s.hosts),
			Series:     s.seriesFromBuckets(time.Time{}, time.Time{}),
		}
		if s.total > 0 {
			resp.AvgMs = s.sumDurMs / float64(s.total)
			resp.SuccessRate = float64(s.success) / float64(s.total) * 100
			resp.ErrorRate = float64(s.errors) / float64(s.total) * 100
		}
		resp.P50Ms, resp.P95Ms, resp.P99Ms = s.percentilesFromRing(Filter{})
		if !s.firstTime.IsZero() {
			ft := s.firstTime
			resp.FirstTime = &ft
		}
		if !s.lastTime.IsZero() {
			lt := s.lastTime
			resp.LastTime = &lt
		}
		resp.Rpm = ratePerMinute(s.total, s.firstTime, s.lastTime)
		return resp
	}

	// filtered: recompute from ring
	resp := StatsResponse{
		Filtered:   true,
		StatusDist: map[string]int64{},
		ClassDist:  map[string]int64{},
		MethodDist: map[string]int64{},
	}
	durs := make([]float64, 0, 1024)
	hostSet := map[string]struct{}{}
	var sumDur float64
	var first, last time.Time
	for _, r := range s.ring {
		if !f.match(r) {
			continue
		}
		resp.Total++
		sumDur += r.DurationMs
		resp.TotalBytes += r.RespBytes
		durs = append(durs, r.DurationMs)
		resp.StatusDist[strconv.Itoa(r.Status)]++
		resp.ClassDist[r.Class]++
		if r.Method != "" {
			resp.MethodDist[r.Method]++
		}
		hostSet[r.Host] = struct{}{}
		if isError(r.Status) {
			resp.Errors++
		}
		if isSuccess(r.Status) {
			resp.Success++
		}
		if r.DurationMs > resp.MaxMs {
			resp.MaxMs = r.DurationMs
		}
		if !r.Time.IsZero() {
			if first.IsZero() || r.Time.Before(first) {
				first = r.Time
			}
			if r.Time.After(last) {
				last = r.Time
			}
		}
	}
	if resp.Total > 0 {
		resp.AvgMs = sumDur / float64(resp.Total)
		resp.SuccessRate = float64(resp.Success) / float64(resp.Total) * 100
		resp.ErrorRate = float64(resp.Errors) / float64(resp.Total) * 100
	}
	resp.P50Ms = percentile(durs, 50)
	resp.P95Ms = percentile(durs, 95)
	resp.P99Ms = percentile(durs, 99)
	resp.HostCount = len(hostSet)
	resp.Series = s.seriesFromRing(f)
	if !first.IsZero() {
		resp.FirstTime = &first
	}
	if !last.IsZero() {
		resp.LastTime = &last
	}
	resp.Rpm = ratePerMinute(resp.Total, first, last)
	return resp
}

func (s *Store) percentilesFromRing(f Filter) (p50, p95, p99 float64) {
	durs := make([]float64, 0, len(s.ring))
	for _, r := range s.ring {
		if f.match(r) {
			durs = append(durs, r.DurationMs)
		}
	}
	return percentile(durs, 50), percentile(durs, 95), percentile(durs, 99)
}

// seriesFromBuckets builds an adaptively down-sampled timeseries from the all-time
// minute buckets (used for the unfiltered, host-agnostic view).
func (s *Store) seriesFromBuckets(from, to time.Time) []SeriesPoint {
	if len(s.buckets) == 0 {
		return []SeriesPoint{}
	}
	keys := make([]int64, 0, len(s.buckets))
	for k := range s.buckets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	span := keys[len(keys)-1] - keys[0]
	step := adaptiveStep(span)
	agg := map[int64]*SeriesPoint{}
	var order []int64
	for _, k := range keys {
		b := s.buckets[k]
		gk := k / step * step
		p := agg[gk]
		if p == nil {
			p = &SeriesPoint{T: gk * 1000}
			agg[gk] = p
			order = append(order, gk)
		}
		p.Count += b.Count
		p.Errors += b.Errors
		p.AvgMs += b.SumDurMs // temp sum, divided below
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]SeriesPoint, 0, len(order))
	for _, gk := range order {
		p := agg[gk]
		if p.Count > 0 {
			p.AvgMs = p.AvgMs / float64(p.Count)
		}
		out = append(out, *p)
	}
	return out
}

func (s *Store) seriesFromRing(f Filter) []SeriesPoint {
	type acc struct {
		count, errs int64
		sum         float64
	}
	var minT, maxT int64
	tmp := []*Record{}
	for _, r := range s.ring {
		if !f.match(r) || r.Time.IsZero() {
			continue
		}
		tmp = append(tmp, r)
		u := r.Time.Unix()
		if minT == 0 || u < minT {
			minT = u
		}
		if u > maxT {
			maxT = u
		}
	}
	if len(tmp) == 0 {
		return []SeriesPoint{}
	}
	step := adaptiveStep(maxT - minT)
	agg := map[int64]*acc{}
	var order []int64
	for _, r := range tmp {
		gk := r.Time.Unix() / step * step
		a := agg[gk]
		if a == nil {
			a = &acc{}
			agg[gk] = a
			order = append(order, gk)
		}
		a.count++
		a.sum += r.DurationMs
		if isError(r.Status) {
			a.errs++
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]SeriesPoint, 0, len(order))
	for _, gk := range order {
		a := agg[gk]
		avg := 0.0
		if a.count > 0 {
			avg = a.sum / float64(a.count)
		}
		out = append(out, SeriesPoint{T: gk * 1000, Count: a.count, Errors: a.errs, AvgMs: avg})
	}
	return out
}

// adaptiveStep keeps the timeseries to a sane number of points: 1m / 5m / 15m / 1h.
func adaptiveStep(spanSec int64) int64 {
	switch {
	case spanSec <= 0:
		return 60
	case spanSec <= 2*3600:
		return 60
	case spanSec <= 12*3600:
		return 300
	case spanSec <= 2*24*3600:
		return 900
	default:
		return 3600
	}
}

// --- host / url / ip / requests / detail / meta queries ---

type HostSummary struct {
	Host        string  `json:"host"`
	Count       int64   `json:"count"`
	Errors      int64   `json:"errors"`
	SuccessRate float64 `json:"successRate"`
	AvgMs       float64 `json:"avgMs"`
	RespBytes   int64   `json:"respBytes"`
	UniqueURLs  int     `json:"uniqueUrls"`
	LastSeen    time.Time `json:"lastSeen"`
}

func (s *Store) Hosts() []HostSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]HostSummary, 0, len(s.hosts))
	for _, h := range s.hosts {
		avg := 0.0
		if h.Count > 0 {
			avg = h.SumDurMs / float64(h.Count)
		}
		sr := 0.0
		if h.Count > 0 {
			sr = float64(h.Success) / float64(h.Count) * 100
		}
		out = append(out, HostSummary{
			Host:        h.Host,
			Count:       h.Count,
			Errors:      h.Errors,
			SuccessRate: sr,
			AvgMs:       avg,
			RespBytes:   h.RespBytes,
			UniqueURLs:  len(h.urls),
			LastSeen:    h.LastSeen,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Count > out[j].Count })
	return out
}

func (s *Store) HostURLs(host string, limit int) []URLStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := s.hosts[host]
	if h == nil {
		return []URLStat{}
	}
	out := make([]URLStat, 0, len(h.urls))
	for _, u := range h.urls {
		c := *u
		if c.Count > 0 {
			c.AvgMs = c.SumDurMs / float64(c.Count)
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Count > out[j].Count })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (s *Store) Requests(f Filter, limit, offset int) ([]Record, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	matched := make([]*Record, 0, 256)
	for i := len(s.ring) - 1; i >= 0; i-- { // newest first
		if f.match(s.ring[i]) {
			matched = append(matched, s.ring[i])
		}
	}
	total := len(matched)
	if offset > total {
		offset = total
	}
	end := offset + limit
	if limit <= 0 || end > total {
		end = total
	}
	out := make([]Record, 0, end-offset)
	for _, r := range matched[offset:end] {
		out = append(out, r.summary())
	}
	return out, total
}

func (s *Store) Detail(id uint64) (*Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.byID[id]
	return r, ok
}

func (s *Store) Errors(f Filter, limit int) []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Record, 0, limit)
	for i := len(s.errRing) - 1; i >= 0; i-- {
		r := s.errRing[i]
		if !f.match(r) {
			continue
		}
		out = append(out, r.summary())
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

func (s *Store) IPs(f Filter, limit int) []IPStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]IPStat, 0, len(s.ips))
	for _, ip := range s.ips {
		if !f.From.IsZero() && ip.LastSeen.Before(f.From) {
			continue
		}
		if !f.To.IsZero() && ip.LastSeen.After(f.To) {
			continue
		}
		if f.IP != "" && !strings.Contains(ip.IP, f.IP) && !strings.Contains(ip.EdgeIP, f.IP) {
			continue
		}
		out = append(out, *ip)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LastSeen.After(out[j].LastSeen) })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

type MetaResponse struct {
	Hosts         []string   `json:"hosts"`
	Excluded      []string   `json:"excluded"`
	ExcludedPaths []PathRule `json:"excludedPaths"`
	FirstTime     *time.Time `json:"firstTime,omitempty"`
	LastTime      *time.Time `json:"lastTime,omitempty"`
	Total         int64      `json:"total"`
	RingCap       int        `json:"ringCap"`
	RingSize      int        `json:"ringSize"`
}

func (s *Store) Meta() MetaResponse {
	s.mu.RLock()
	defer s.mu.RUnlock()
	hosts := make([]string, 0, len(s.hosts))
	for h := range s.hosts {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	excl := s.excludedConfigLocked()
	m := MetaResponse{Hosts: hosts, Excluded: excl.Hosts, ExcludedPaths: excl.Paths, Total: s.total, RingCap: s.ringCap, RingSize: len(s.ring)}
	if !s.firstTime.IsZero() {
		ft := s.firstTime
		m.FirstTime = &ft
	}
	if !s.lastTime.IsZero() {
		lt := s.lastTime
		m.LastTime = &lt
	}
	return m
}

// --- helpers ---

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	cp := make([]float64, len(values))
	copy(cp, values)
	sort.Float64s(cp)
	if p <= 0 {
		return cp[0]
	}
	if p >= 100 {
		return cp[len(cp)-1]
	}
	rank := p / 100 * float64(len(cp)-1)
	lo := int(rank)
	frac := rank - float64(lo)
	if lo+1 < len(cp) {
		return cp[lo] + frac*(cp[lo+1]-cp[lo])
	}
	return cp[lo]
}

func ratePerMinute(total int64, first, last time.Time) float64 {
	if total == 0 || first.IsZero() || last.IsZero() {
		return 0
	}
	mins := last.Sub(first).Minutes()
	if mins < 1 {
		return float64(total)
	}
	return float64(total) / mins
}

func cloneStr(m map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func codesToStrings(m map[int]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[strconv.Itoa(k)] = v
	}
	return out
}
