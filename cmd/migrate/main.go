// Command migrate brings the database schema up to date.
package main

import (
	"context"
	"log/slog"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

func main() {
	app.Main("migrate", func(ctx context.Context, log *slog.Logger) error {
		pool, err := app.OpenDB(ctx, 2)
		if err != nil {
			return err
		}
		defer pool.Close()
		if err := store.Migrate(ctx, pool); err != nil {
			return err
		}
		log.Info("schema is up to date")
		return nil
	})
}
