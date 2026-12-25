// Command api serves the gRPC interface.
package main

import (
	"context"
	"log/slog"
	"net"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/api"
	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/handlers"
	"github.com/Jason-Lukose/distributed-job-queue/internal/ops"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

const drainTimeout = 15 * time.Second

func main() { app.Main("api", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env app.Env
	// There is no authentication yet, so only this machine can connect by default.
	addr := env.String("LISTEN_ADDR", "127.0.0.1:50051")
	opsAddr := env.OpsAddr()
	limits := env.Limits()
	conns := env.Int("DB_MAX_CONNS", 20)
	if err := env.Err(); err != nil {
		return err
	}
	pool, err := app.OpenDB(ctx, conns)
	if err != nil {
		return err
	}
	defer pool.Close()
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	jobs := store.New(pool).WithLimits(limits)
	reg := ops.NewRegistry(jobs)
	srv := api.NewServer(jobs, handlers.Types(), log, reg)
	stopOps, err := ops.Serve(ctx, opsAddr, reg, ops.Alive)
	if err != nil {
		return err
	}
	defer stopOps()
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()
	log.Info("listening", "address", addr)

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	log.Info("draining requests")
	force := time.AfterFunc(drainTimeout, srv.Stop)
	defer force.Stop()
	srv.GracefulStop()
	return nil
}
