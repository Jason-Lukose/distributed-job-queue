// Package ops gives every service the same HTTP endpoints for operators:
// GET /metrics for Prometheus, GET /healthz for liveness probes, and GET /readyz
// for readiness probes.
package ops

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Pulse shows that a loop is still going round. A loop that hangs stops
// beating, which is the kind of fault that a restart can fix.
type Pulse struct {
	limit time.Duration
	last  atomic.Int64
}

// NewPulse returns a Pulse that is healthy until limit passes without a Beat.
func NewPulse(limit time.Duration) *Pulse {
	p := &Pulse{limit: limit}
	p.Beat()
	return p
}

// Beat records progress. A failed try counts: the loop is alive, and
// restarting it would not bring back PostgreSQL or Kafka.
func (p *Pulse) Beat() { p.last.Store(time.Now().UnixNano()) }

// Check returns an error if the loop has stopped.
func (p *Pulse) Check() error {
	if time.Since(time.Unix(0, p.last.Load())) > p.limit {
		return errors.New("main loop has stopped")
	}
	return nil
}

// Alive is a check for a service whose process answering is proof enough.
func Alive() error { return nil }

// Checks answer the probes. Live fails if a restart would help. Ready fails if
// calls should go to another replica for now; nil means whenever it is alive.
type Checks struct {
	Live  func() error
	Ready func(context.Context) error
}

// Handler serves the endpoints.
func Handler(reg *prometheus.Registry, checks Checks) http.Handler {
	live := func(context.Context) error { return checks.Live() }
	if checks.Ready == nil {
		checks.Ready = live
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("GET /healthz", probe(live))
	mux.Handle("GET /readyz", probe(checks.Ready))
	return mux
}

func probe(check func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		// The reason may name internal addresses, so it is not shown.
		if check(ctx) != nil {
			http.Error(w, "failing", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	}
}

// NewRegistry returns a registry with the standard Go and process metrics.
func NewRegistry(extra ...prometheus.Collector) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	reg.MustRegister(extra...)
	return reg
}

// Serve answers on addr until the returned function is called.
func Serve(ctx context.Context, addr string, reg *prometheus.Registry, checks Checks) (stop func(), err error) {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: Handler(reg, checks), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(lis) }()
	return func() { _ = srv.Close() }, nil
}
