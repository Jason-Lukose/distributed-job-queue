// Command testserver receives webhooks during local runs.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testserver"
)

func main() {
	app.Main("testserver", func(ctx context.Context, log *slog.Logger) error {
		var env app.Env
		srv := &http.Server{
			Addr: env.String("LISTEN_ADDR", "127.0.0.1:8080"), Handler: testserver.New(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		served := make(chan error, 1)
		go func() { served <- srv.ListenAndServe() }()
		log.Info("listening", "address", srv.Addr)
		select {
		case err := <-served:
			return err
		case <-ctx.Done():
			return srv.Close()
		}
	})
}
