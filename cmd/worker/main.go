// Command worker claims jobs and runs them.
package main

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/handlers"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/worker"
)

func main() { app.Main("worker", run) }

func run(ctx context.Context, log *slog.Logger) error {
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	var env app.Env
	concurrency := env.Int("WORKER_CONCURRENCY", 8)
	cfg := worker.Config{
		ID:            env.String("WORKER_ID", host),
		Concurrency:   int(concurrency),
		Lease:         env.Duration("WORKER_LEASE", 30*time.Second),
		Heartbeat:     env.Duration("WORKER_HEARTBEAT", 10*time.Second),
		Poll:          env.Duration("WORKER_POLL", 500*time.Millisecond),
		ReapInterval:  env.Duration("WORKER_REAP_INTERVAL", 5*time.Second),
		ShutdownGrace: env.Duration("WORKER_SHUTDOWN_GRACE", 20*time.Second),
		StopGrace:     env.Duration("WORKER_STOP_GRACE", 5*time.Second),
		BackoffBase:   env.Duration("WORKER_BACKOFF_BASE", time.Second),
		BackoffMax:    env.Duration("WORKER_BACKOFF_MAX", 5*time.Minute),
	}
	allowed := strings.Split(env.String("CALLBACK_ALLOWLIST", ""), ",")
	if err := env.Err(); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	// Each running job may need a connection to heartbeat or record its
	// result; the extra two are for claiming and reaping.
	pool, err := app.OpenDB(context.WithoutCancel(ctx), concurrency+2)
	if err != nil {
		return err
	}
	defer pool.Close()
	log.Info("started", "worker", cfg.ID, "concurrency", cfg.Concurrency)
	worker.New(cfg, store.New(pool), map[string]handlers.Func{
		handlers.TypeChecksum:     handlers.Checksum,
		handlers.TypeFlaky:        handlers.Flaky,
		handlers.TypeHTTPCallback: handlers.HTTPCallback(allowed),
	}, log).Run(ctx)
	return nil
}
