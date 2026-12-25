// Package testserver is a webhook receiver that ignores repeated idempotency
// keys, as a real receiver must when delivery is at least once.
package testserver

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
)

// Accepted counts the successful requests for each idempotency key. A key has
// its effect once; any further requests for it were repeats.
type Accepted map[string]int

type server struct {
	mu       sync.Mutex
	accepted Accepted
	failures map[string]int
}

// New returns the server. POST /callback records a key; its optional fail_first=N
// parameter returns 503 for a key's first N requests. GET /accepted reports
// Accepted.
func New() http.Handler {
	s := &server{accepted: Accepted{}, failures: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /callback", s.callback)
	mux.HandleFunc("GET /accepted", s.report)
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
	if s.failures[key] < failFirst {
		s.failures[key]++
		http.Error(w, "simulated outage", http.StatusServiceUnavailable)
		return
	}
	s.accepted[key]++
	w.WriteHeader(http.StatusOK)
}

func (s *server) report(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.accepted)
}
