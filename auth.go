package main

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// Auth guards the API with a single shared access key. The key may be provided either
// as the X-Access-Key header (used by fetch calls) or as an ?access_key= query param
// (needed for Server-Sent Events, since EventSource cannot set custom headers).
//
// When no key is configured the API is open (local dev). /api/health and CORS preflight
// are always public.
type Auth struct {
	key string
}

func (a Auth) enabled() bool { return a.key != "" }

func (a Auth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !a.enabled() ||
			r.Method == http.MethodOptions ||
			r.URL.Path == "/api/health" ||
			!strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		provided := r.Header.Get("X-Access-Key")
		if provided == "" {
			provided = r.URL.Query().Get("access_key")
		}
		if subtle.ConstantTimeCompare([]byte(provided), []byte(a.key)) != 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized: missing or invalid access key"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}
