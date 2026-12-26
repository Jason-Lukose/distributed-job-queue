// Command api serves the gRPC interface.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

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
	addr := env.String("LISTEN_ADDR", "127.0.0.1:50052")
	// Without TLS or login; see api.OldServer. Off unless set.
	oldAddr := env.String("INSECURE_LISTEN_ADDR", "")
	files := env.TLSFiles()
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
	jobs := store.New(pool).WithLimits(limits)
	reg := ops.NewRegistry(jobs)
	service := api.New(jobs, handlers.Types(), log, reg)
	secure, err := files.Server()
	if err != nil {
		return err
	}
	servers := map[string]*grpc.Server{addr: service.Server(secure)}
	if oldAddr == addr {
		return errors.New("INSECURE_LISTEN_ADDR must differ from LISTEN_ADDR")
	}
	if oldAddr != "" {
		log.Warn("also serving without TLS or login; turn this off after the upgrade", "address", oldAddr)
		servers[oldAddr] = service.OldServer()
	}
	// Restarting would not bring PostgreSQL back, so only readiness checks it.
	stopOps, err := ops.Serve(ctx, opsAddr, reg, ops.Checks{Live: ops.Alive, Ready: jobs.Ping})
	if err != nil {
		return err
	}
	defer stopOps()
	served := make(chan error, len(servers))
	for addr, srv := range servers {
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
		if err != nil {
			return err
		}
		go func() { served <- srv.Serve(lis) }()
		log.Info("listening", "address", addr)
	}

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	log.Info("draining requests")
	var wg sync.WaitGroup
	for _, srv := range servers {
		wg.Go(func() {
			force := time.AfterFunc(drainTimeout, srv.Stop)
			defer force.Stop()
			srv.GracefulStop()
		})
	}
	wg.Wait()
	return nil
}
