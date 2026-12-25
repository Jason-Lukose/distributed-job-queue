// Package ops gives every service the same HTTP endpoints for operators:
// GET /metrics for Prometheus and GET /healthz for liveness probes.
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

// Handler serves the endpoints.
func Handler(reg *prometheus.Registry, check func() error) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if err := check(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// NewRegistry returns a registry with the standard Go and process metrics.
func NewRegistry(extra ...prometheus.Collector) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	reg.MustRegister(extra...)
	return reg
}

// Serve answers on addr until the returned function is called.
func Serve(ctx context.Context, addr string, reg *prometheus.Registry, check func() error) (stop func(), err error) {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: Handler(reg, check), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(lis) }()
	return func() { _ = srv.Close() }, nil
}
