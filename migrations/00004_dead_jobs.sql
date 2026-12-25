-- +goose NO TRANSACTION
-- +goose Up

-- For counting recent dead jobs, which raise an alert. CONCURRENTLY lets job
-- traffic continue while the index is built. An interrupted build leaves an
-- unusable index behind, so remove that first.
DROP INDEX CONCURRENTLY IF EXISTS jobs_dead;
CREATE INDEX CONCURRENTLY jobs_dead ON jobs (finished_at) WHERE status = 'dead';

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS jobs_dead;
