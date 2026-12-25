// Package testserver is a webhook receiver that ignores repeated idempotency
// keys, as a real receiver must when delivery is at least once.
package testserver

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
)

// Stats counts what the server has seen.
type Stats struct {
	Requests int `json:"requests"`
	// Effects counts distinct keys accepted: the work actually done.
	Effects int `json:"effects"`
}

type server struct {
	mu       sync.Mutex
	stats    Stats
	accepted map[string]bool
	failures map[string]int
}

// New returns the server. POST /callback records a key; its optional fail_first=N
// parameter returns 503 for a key's first N requests. GET /stats reports counts.
func New() http.Handler {
	s := &server{accepted: map[string]bool{}, failures: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /callback", s.callback)
	mux.HandleFunc("GET /stats", s.report)
	return mux
}

func (s *server) callback(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		http.Error(w, "missing Idempotency-Key", http.StatusBadRequest)
		return
	}
	failFirst, _ := strconv.Atoi(r.URL.Query().Get("fail_first"))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Requests++
	if s.failures[key] < failFirst {
		s.failures[key]++
		http.Error(w, "simulated outage", http.StatusServiceUnavailable)
		return
	}
	if !s.accepted[key] {
		s.accepted[key] = true
		s.stats.Effects++
	}
	w.WriteHeader(http.StatusOK)
}

func (s *server) report(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.stats)
}
