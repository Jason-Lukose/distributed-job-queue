package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/Jason-Lukose/distributed-job-queue/migrations"
)

// Migrate brings the schema up to date.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	p, closeDB, err := migrator(pool)
	if err != nil {
		return err
	}
	defer closeDB()
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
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
