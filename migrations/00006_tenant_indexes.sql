-- +goose NO TRANSACTION
-- +goose Up

-- For counting a tenant's running jobs and finding its held ones. See 00004
-- for why these are built CONCURRENTLY and dropped first.
DROP INDEX CONCURRENTLY IF EXISTS jobs_running_by_tenant;
CREATE INDEX CONCURRENTLY jobs_running_by_tenant ON jobs (tenant_id) WHERE status = 'running';
DROP INDEX CONCURRENTLY IF EXISTS jobs_held;
CREATE INDEX CONCURRENTLY jobs_held ON jobs (tenant_id, hold_rank) WHERE status = 'queued' AND hold_rank IS NOT NULL;
-- For the first held job of one priority, behind many of another.
DROP INDEX CONCURRENTLY IF EXISTS jobs_held_by_priority;
CREATE INDEX CONCURRENTLY jobs_held_by_priority ON jobs (tenant_id, priority, hold_rank) WHERE status = 'queued' AND hold_rank IS NOT NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS jobs_held_by_priority;
DROP INDEX CONCURRENTLY IF EXISTS jobs_held;
DROP INDEX CONCURRENTLY IF EXISTS jobs_running_by_tenant;
