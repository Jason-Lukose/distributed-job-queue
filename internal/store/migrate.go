package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/Jason-Lukose/distributed-job-queue/migrations"
)

const lockNotAvailable = "55P03" // what PostgreSQL reports when lock_timeout ends

// Migrate brings the schema up to date.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	p, closeDB, err := migrator(pool)
	if err != nil {
		return err
	}
	defer closeDB()
	for {
		_, err := p.Up(ctx)
		var pgErr *pgconn.PgError
		switch {
		case err == nil:
			return nil
		case !errors.As(err, &pgErr) || pgErr.Code != lockNotAvailable:
			return fmt.Errorf("migrate up: %w", err)
		}
		// The table was busy. Let job traffic through before trying again.
		select {
		case <-ctx.Done():
			return fmt.Errorf("migrate up: %w", err)
		case <-time.After(time.Second):
		}
	}
}

// GrantScaler lets a database login count running jobs and see nothing else.
// The autoscaler uses it.
func GrantScaler(ctx context.Context, pool *pgxpool.Pool, login string) error {
	if _, err := pool.Exec(ctx, "GRANT SELECT (status) ON jobs TO "+pgx.Identifier{login}.Sanitize()); err != nil {
		return fmt.Errorf("grant %s: %w", login, err)
	}
	return nil
}

func migrator(pool *pgxpool.Pool) (*goose.Provider, func(), error) {
	db := stdlib.OpenDBFromPool(pool)
	p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS)
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("load migrations: %w", err)
	}
	return p, func() { _ = db.Close() }, nil
}
