// Command scheduler requeues expired leases and announces due jobs.
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/scheduler"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

func main() { app.Main("scheduler", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	cfg := scheduler.Config{
		Tick:  env.Duration("SCHEDULER_TICK", 500*time.Millisecond),
		Elect: env.Duration("SCHEDULER_ELECT", 2*time.Second),
	}
	if err := env.Err(); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	// The leader works one call at a time; the lock has its own connection.
	pool, err := app.OpenDB(ctx, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	log.Info("started")
	scheduler.New(cfg, pool, store.New(pool), log).Run(ctx)
	return nil
}
