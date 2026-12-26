// Command publisher moves job announcements from PostgreSQL to Kafka.
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/ops"
	"github.com/Jason-Lukose/distributed-job-queue/internal/publisher"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

func main() { app.Main("publisher", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	kafka := env.Kafka()
	opsAddr := env.OpsAddr()
	poll := env.Duration("PUBLISHER_POLL", 100*time.Millisecond)
	retry := env.Duration("PUBLISHER_RETRY_WAIT", time.Second)
	if err := env.Err(); err != nil {
		return err
	}
	pool, err := app.OpenDB(context.WithoutCancel(ctx), 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	producer, err := queue.NewProducer(kafka)
	if err != nil {
		return err
	}
	defer producer.Close()
	log.Info("started")
	p := publisher.New(store.New(pool), producer, poll, retry, log)
	stopOps, err := ops.Serve(ctx, opsAddr, ops.NewRegistry(), ops.Checks{Live: p.Health})
	if err != nil {
		return err
	}
	defer stopOps()
	p.Run(ctx)
	return nil
}
