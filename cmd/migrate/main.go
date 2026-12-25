// Command migrate brings the database schema up to date and creates the Kafka topic.
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

func main() {
	app.Main("migrate", func(ctx context.Context, log *slog.Logger) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		var env app.Env
		kafka := env.Kafka()
		scaler := env.String("SCALER_LOGIN", "")
		if err := env.Err(); err != nil {
			return err
		}
		pool, err := app.OpenDB(ctx, 2)
		if err != nil {
			return err
		}
		defer pool.Close()
		if err := store.Migrate(ctx, pool); err != nil {
			return err
		}
		log.Info("schema is up to date")
		if scaler != "" {
			if err := store.GrantScaler(ctx, pool, scaler); err != nil {
				return err
			}
		}
		if err := queue.EnsureTopics(ctx, kafka); err != nil {
			return err
		}
		log.Info("topics are ready", "topics", kafka.Topics())
		return nil
	})
}
