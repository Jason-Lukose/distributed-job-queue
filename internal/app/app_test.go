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
