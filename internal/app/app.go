// Package app holds the start-up code shared by the binaries.
package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/tlsconf"
	"github.com/Jason-Lukose/distributed-job-queue/internal/tracing"
)

// Main runs a service until it returns or receives SIGINT or SIGTERM.
func Main(name string, run func(context.Context, *slog.Logger) error) {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("service", name)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	flush, err := tracing.Setup(ctx, name)
	if err == nil {
		err = run(ctx, log)
		flush()
	}
	stop()
	if err != nil {
		log.Error("stopped", "error", err)
		os.Exit(1)
	}
}

// OpenDB connects using the standard PGHOST, PGUSER, PGPASSWORD, and related
// variables. It does not wait for the server to be reachable. The server must
// prove its identity: the weaker modes, one of which is the default, would send
// jobs to anyone who claims to be PostgreSQL.
func OpenDB(ctx context.Context, maxConns int32) (*pgxpool.Pool, error) {
	if mode := os.Getenv("PGSSLMODE"); mode != "verify-full" && mode != "disable" {
		return nil, errors.New("PGSSLMODE must be verify-full, or disable for a database on this machine")
	}
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		// The parse error can quote connection settings, so it is not shown.
		return nil, errors.New("invalid PG* environment variables")
	}
	cfg.MaxConns = maxConns
	// If a program vanishes in the middle of a transaction, its row locks must
	// not outlive it for long. No transaction here is quiet for this long.
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "60s"
	return pgxpool.NewWithConfig(ctx, cfg)
}

// Env reads settings and remembers every invalid one.
type Env struct{ errs []error }

// Err returns all problems found so far.
func (e *Env) Err() error { return errors.Join(e.errs...) }

// String returns a variable or its default.
func (e *Env) String(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// Int returns a whole number of at least one.
func (e *Env) Int(name string, def int32) int32 { return e.whole(name, def, 1) }

func (e *Env) whole(name string, def, least int32) int32 {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil || n < int64(least) {
		e.errs = append(e.errs, fmt.Errorf("%s must be a whole number of at least %d", name, least))
	}
	return int32(n)
}

// Limits returns the limits for tenants that have none of their own. Zero turns
// one off.
func (e *Env) Limits() store.Limits {
	return store.Limits{MaxRunning: e.whole("TENANT_MAX_RUNNING", 48, 0), SubmitRate: e.whole("TENANT_SUBMIT_RATE", 100, 0)}
}

// Duration returns a time such as "30s".
func (e *Env) Duration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s must be a duration such as 30s", name))
	}
	return d
}

// OpsAddr is where /metrics and /healthz are served. Only this machine can
// connect by default.
func (e *Env) OpsAddr() string { return e.String("OPS_ADDR", "127.0.0.1:0") }

// TLSFiles names this program's certificate and the CA that it believes.
func (e *Env) TLSFiles() tlsconf.Files {
	return tlsconf.Files{Cert: e.String("TLS_CERT_FILE", ""), Key: e.String("TLS_KEY_FILE", ""), CA: e.String("TLS_CA_FILE", "")}
}

// Kafka returns the broker, topic, and group settings. Connections use TLS
// unless KAFKA_TLS is "off".
func (e *Env) Kafka() queue.Config {
	var secure *tls.Config
	if e.String("KAFKA_TLS", "on") != "off" {
		var err error
		if secure, err = e.TLSFiles().Client(); err != nil {
			e.errs = append(e.errs, fmt.Errorf("TLS to Kafka: %w", err))
		}
	}
	return queue.Config{
		TLS:     secure,
		Brokers: strings.Split(e.String("KAFKA_BROKERS", "127.0.0.1:9092"), ","),
		Topic:   e.String("KAFKA_TOPIC", "jobs.ready"),
		Group:   e.String("KAFKA_GROUP", "workers"),

		Replicas: int16(min(e.Int("KAFKA_REPLICATION", 1), 100)), //nolint:gosec // bounded
	}
}
