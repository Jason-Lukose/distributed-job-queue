// Package testdb gives each test its own empty PostgreSQL database.
package testdb

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Image matches the version used by compose.yaml.
const Image = "postgres:18.7-alpine"

var (
	once     sync.Once
	baseURL  string
	startErr error
	counter  atomic.Int64
)

// start runs one server per test binary. The testcontainers reaper removes it
// after the test process exits, even if that process crashes.
func start() {
	ctx := context.Background()
	c, err := postgres.Run(ctx, Image,
		postgres.WithDatabase("postgres"), postgres.WithUsername("test"), postgres.WithPassword("test"),
		// These databases are thrown away, so skip disk syncs. This speeds up
		// commits without changing locking or visibility, which tests rely on.
		testcontainers.WithCmdArgs("-c", "fsync=off", "-c", "max_connections=300"),
		postgres.BasicWaitStrategies())
	if err != nil {
		startErr = err
		return
	}
	baseURL, startErr = c.ConnectionString(ctx, "sslmode=disable")
}

// New returns a pool connected to a fresh, unmigrated database.
func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	once.Do(start)
	if startErr != nil {
		t.Fatalf("start PostgreSQL (is Docker running?): %v", startErr)
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, baseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("t%d", counter.Add(1))
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	q := u.Query()
	q.Set("pool_max_conns", "10")
	u.RawQuery = q.Encode()
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Cut makes the pool's database unreachable: it drops every connection and
// refuses new ones, as a crashed or restarting server would. Call the returned
// function to bring the database back.
func Cut(t *testing.T, pool *pgxpool.Pool) (restore func()) {
	t.Helper()
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, baseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	name := pool.Config().ConnConfig.Database
	exec := func(sql string) {
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Error(err)
		}
	}
	exec("ALTER DATABASE " + name + " ALLOW_CONNECTIONS false")
	exec("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + name + "'")
	return func() { exec("ALTER DATABASE " + name + " ALLOW_CONNECTIONS true") }
}
