-- +goose NO TRANSACTION
-- +goose Up

-- jobs_to_dispatch listed every queued job, so PostgreSQL could use it for any
-- query about queued jobs. If it last counted rows while the queue was empty, it
-- took that index to be free, and then read the whole backlog to submit or claim
-- a single job. This one holds the same rows, but only a query that names the
-- same expression can use it.
--
-- The previous version keeps working without the old index, only slower: its
-- scheduler reads the whole table until it is replaced.
DROP INDEX CONCURRENTLY IF EXISTS jobs_next_look;
CREATE INDEX CONCURRENTLY jobs_next_look ON jobs ((CASE WHEN status = 'queued' THEN dispatch_at END))
    WHERE (CASE WHEN status = 'queued' THEN dispatch_at END) IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS jobs_to_dispatch;
-- PostgreSQL knows nothing about the values of a new expression until it has
-- counted them, and would read the whole table instead.
ANALYZE jobs;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS jobs_to_dispatch;
CREATE INDEX CONCURRENTLY jobs_to_dispatch ON jobs (dispatch_at) WHERE status = 'queued';
DROP INDEX CONCURRENTLY IF EXISTS jobs_next_look;
