package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/metadata"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

// keyring makes one API key for each tenant that a check uses.
type keyring struct {
	store *store.Store
	run   string // the name of every key

	mu       sync.Mutex
	byTenant map[string]string
}

// login returns a context whose calls carry the tenant's key.
func (k *keyring) login(ctx context.Context, tenant string) (context.Context, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.byTenant[tenant] == "" {
		key, err := k.store.CreateKey(ctx, tenant, k.run)
		if err != nil {
			return ctx, err
		}
		k.byTenant[tenant] = key
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+k.byTenant[tenant]), nil
}

func (k *keyring) remove(pool *pgxpool.Pool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, `DELETE FROM api_keys WHERE name = $1`, k.run); err != nil {
		fmt.Fprintln(os.Stderr, "could not delete this run's API keys:", err)
	}
}
