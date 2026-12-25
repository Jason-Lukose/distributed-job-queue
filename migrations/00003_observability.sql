-- +goose Up

-- The W3C trace context of the request that submitted the job. Every later
-- step continues that trace, however long the job waits or often it retries.
ALTER TABLE jobs ADD COLUMN trace_parent text NOT NULL DEFAULT '';

-- For counting recent dead jobs, which raise an alert.
CREATE INDEX jobs_dead ON jobs (finished_at) WHERE status = 'dead';

-- +goose Down
DROP INDEX jobs_dead;
ALTER TABLE jobs DROP COLUMN trace_parent;
