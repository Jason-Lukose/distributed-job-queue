// Command web serves the status page. It is an ordinary client of the API and
// has no rights of its own: each visitor signs in with an API key.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/web"
)

func main() { app.Main("web", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	// Browsers connect without TLS, so only this machine can by default.
	addr := env.String("LISTEN_ADDR", "127.0.0.1:8081")
	secure, err := env.TLSFiles().Client()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(env.String("API_ADDR", "127.0.0.1:50052"),
		grpc.WithTransportCredentials(credentials.NewTLS(secure)),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	srv := &http.Server{
		Addr: addr, Handler: web.New(pb.NewJobQueueServiceClient(conn), log),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute,
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(grace)
	}()
	log.Info("listening", "address", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-stopped
	return nil
}
