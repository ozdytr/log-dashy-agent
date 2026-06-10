package main

import (
	"encoding/json"
	"strings"
	"time"
)

// Record is the normalized, dashboard-friendly view of one Traefik access-log line.
// Durations are converted to milliseconds; the real client IP is resolved from the
// Cloudflare / proxy headers with ClientHost kept as the edge IP.
type Record struct {
	ID           uint64            `json:"id"`
	Time         time.Time         `json:"time"`         // request start (UTC), from StartUTC || time
	EdgeIP       string            `json:"edgeIp"`       // ClientHost — the Cloudflare / proxy edge that connected
	ClientAddr   string            `json:"clientAddr"`   // ClientHost:port
	RealIP       string            `json:"realIp"`       // resolved real client IP (see RealIPSource)
	RealIPSource string            `json:"realIpSource"` // cf-connecting-ip | x-real-ip | x-forwarded-for | client
	Country      string            `json:"country"`      // Cf-Ipcountry, when present
	Host         string            `json:"host"`         // RequestHost
	Method       string            `json:"method"`
	Path         string            `json:"path"`
	Query        string            `json:"query,omitempty"`
	Protocol     string            `json:"protocol"`
	Scheme       string            `json:"scheme"`
	Status       int               `json:"status"`       // DownstreamStatus (what the client saw)
	OriginStatus int               `json:"originStatus"` // OriginStatus (what the backend returned)
	DurationMs   float64           `json:"durationMs"`   // total Duration
	OriginMs     float64           `json:"originMs"`     // time spent at the origin
	OverheadMs   float64           `json:"overheadMs"`   // proxy overhead
	ReqBytes     int64             `json:"reqBytes"`
	RespBytes    int64             `json:"respBytes"`
	Router       string            `json:"router"`
	Service      string            `json:"service"`
	ServiceURL   string            `json:"serviceUrl"`
	ServiceAddr  string            `json:"serviceAddr"`
	TLSVersion   string            `json:"tlsVersion"`
	TLSCipher    string            `json:"tlsCipher"`
	EntryPoint   string            `json:"entryPoint"`
	RetryCount   int               `json:"retryCount"`
	UserAgent    string            `json:"userAgent"`
	Referer      string            `json:"referer"`
	Class        string            `json:"class"`             // 2xx/3xx/4xx/5xx/err
	Headers      map[string]string `json:"headers,omitempty"` // all request_* headers (detail view only)
}

// summary returns a copy without the heavy Headers map, for list endpoints.
func (r *Record) summary() Record {
	s := *r
	s.Headers = nil
	return s
}

// ParseLine turns one raw JSON log line into a normalized Record.
// It returns ok=false for blank lines or lines that are not valid JSON objects.
func ParseLine(line []byte) (*Record, bool) {
	line = trimSpace(line)
	if len(line) == 0 || line[0] != '{' {
		return nil, false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(line, &m); err != nil {
		return nil, false
	}

	headers := map[string]string{}
	for k, v := range m {
		if strings.HasPrefix(k, "request_") {
			name := strings.TrimPrefix(k, "request_")
			headers[name] = rawStr(v)
		}
	}

	r := &Record{
		EdgeIP:       gjStr(m, "ClientHost"),
		ClientAddr:   gjStr(m, "ClientAddr"),
		Host:         firstNonEmpty(gjStr(m, "RequestHost"), gjStr(m, "RequestAddr")),
		Method:       gjStr(m, "RequestMethod"),
		Path:         gjStr(m, "RequestPath"),
		Protocol:     gjStr(m, "RequestProtocol"),
		Scheme:       gjStr(m, "RequestScheme"),
		Status:       int(gjInt(m, "DownstreamStatus")),
		OriginStatus: int(gjInt(m, "OriginStatus")),
		DurationMs:   nsToMs(gjInt(m, "Duration")),
		OriginMs:     nsToMs(gjInt(m, "OriginDuration")),
		OverheadMs:   nsToMs(gjInt(m, "Overhead")),
		ReqBytes:     gjInt(m, "RequestContentSize"),
		RespBytes:    gjInt(m, "DownstreamContentSize"),
		Router:       gjStr(m, "RouterName"),
		Service:      gjStr(m, "ServiceName"),
		ServiceURL:   gjStr(m, "ServiceURL"),
		ServiceAddr:  gjStr(m, "ServiceAddr"),
		TLSVersion:   gjStr(m, "TLSVersion"),
		TLSCipher:    gjStr(m, "TLSCipher"),
		EntryPoint:   gjStr(m, "entryPointName"),
		RetryCount:   int(gjInt(m, "RetryAttempts")),
		UserAgent:    headers["User-Agent"],
		Referer:      headers["Referer"],
		Headers:      headers,
	}

	// Split path / query so the UI can group cleanly on the path.
	if i := strings.IndexByte(r.Path, '?'); i >= 0 {
		r.Query = r.Path[i+1:]
		r.Path = r.Path[:i]
	}

	r.Time = parseTime(firstNonEmpty(gjStr(m, "StartUTC"), gjStr(m, "StartLocal"), gjStr(m, "time")))
	r.RealIP, r.RealIPSource = resolveRealIP(headers, r.EdgeIP)
	r.Country = headers["Cf-Ipcountry"]
	r.Class = statusClass(r.Status)
	return r, true
}

// resolveRealIP prefers Cf-Connecting-Ip, then X-Real-Ip, then the first hop of
// X-Forwarded-For, and finally falls back to the directly-connected edge IP.
func resolveRealIP(h map[string]string, edge string) (string, string) {
	if v := strings.TrimSpace(h["Cf-Connecting-Ip"]); v != "" {
		return v, "cf-connecting-ip"
	}
	if v := strings.TrimSpace(h["X-Real-Ip"]); v != "" {
		return v, "x-real-ip"
	}
	if v := strings.TrimSpace(h["X-Forwarded-For"]); v != "" {
		if i := strings.IndexByte(v, ','); i >= 0 {
			v = v[:i]
		}
		return strings.TrimSpace(v), "x-forwarded-for"
	}
	return edge, "client"
}

func statusClass(s int) string {
	switch {
	case s == 0:
		return "err"
	case s >= 200 && s < 300:
		return "2xx"
	case s >= 300 && s < 400:
		return "3xx"
	case s >= 400 && s < 500:
		return "4xx"
	case s >= 500:
		return "5xx"
	default:
		return "1xx"
	}
}

// isError treats a missing response (0) and any 4xx/5xx as an error, matching the
// "anything that isn't a healthy response" intent for the recent-errors panel.
func isError(s int) bool { return s == 0 || s >= 400 }

// isSuccess counts 2xx and 3xx as successful for the success-rate metric.
func isSuccess(s int) bool { return s >= 200 && s < 400 }

// --- small JSON / parsing helpers ---

func nsToMs(ns int64) float64 { return float64(ns) / 1e6 }

func gjStr(m map[string]json.RawMessage, k string) string {
	v, ok := m[k]
	if !ok {
		return ""
	}
	return rawStr(v)
}

func rawStr(v json.RawMessage) string {
	if len(v) == 0 {
		return ""
	}
	if v[0] == '"' {
		var s string
		if json.Unmarshal(v, &s) == nil {
			return s
		}
	}
	return strings.Trim(string(v), `"`)
}

func gjInt(m map[string]json.RawMessage, k string) int64 {
	v, ok := m[k]
	if !ok {
		return 0
	}
	var f float64
	if json.Unmarshal(v, &f) == nil {
		return int64(f)
	}
	return 0
}

func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z07:00"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func trimSpace(b []byte) []byte {
	start, end := 0, len(b)
	for start < end && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n') {
		start++
	}
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n') {
		end--
	}
	return b[start:end]
}
