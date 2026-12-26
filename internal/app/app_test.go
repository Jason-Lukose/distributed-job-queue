package app

import (
	"context"
	"strconv"
	"testing"

	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

// A program that vanishes in the middle of a transaction must not keep its locks.
func TestOpenDBLimitsIdleTransactions(t *testing.T) {
	c := testdb.New(t).Config().ConnConfig
	t.Setenv("PGHOST", c.Host)
	t.Setenv("PGPORT", strconv.Itoa(int(c.Port)))
	t.Setenv("PGUSER", c.User)
	t.Setenv("PGPASSWORD", c.Password)
	t.Setenv("PGDATABASE", c.Database)
	t.Setenv("PGSSLMODE", "disable")
	pool, err := OpenDB(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var got string
	if err := pool.QueryRow(context.Background(), `SHOW idle_in_transaction_session_timeout`).Scan(&got); err != nil || got != "1min" {
		t.Errorf("got %q, want 1min (err %v)", got, err)
	}
}

// Forgetting a setting must stop a program, not make it send plain text.
func TestTLSIsNotOptional(t *testing.T) {
	for _, mode := range []string{"", "prefer", "require", "verify-ca"} {
		t.Setenv("PGSSLMODE", mode)
		if pool, err := OpenDB(t.Context(), 1); err == nil {
			pool.Close()
			t.Errorf("PGSSLMODE=%q was accepted", mode)
		}
	}
	for value, wantErr := range map[string]bool{"": true, "on": true, "false": true, "off": false} {
		t.Setenv("KAFKA_TLS", value)
		t.Setenv("TLS_CA_FILE", "")
		var env Env
		if cfg := env.Kafka(); (env.Err() != nil) != wantErr || cfg.TLS != nil {
			t.Errorf("KAFKA_TLS=%q without a CA: err=%v, TLS=%v", value, env.Err(), cfg.TLS)
		}
	}
}
