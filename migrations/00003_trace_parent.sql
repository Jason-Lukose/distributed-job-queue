-- +goose Up

-- Adding a column takes only a moment, but it must first wait for every open
-- transaction on the table, and all job traffic queues up behind it. Give up
-- quickly instead; Migrate tries again.
SET LOCAL lock_timeout = '2s';

-- The W3C trace context of the request that submitted the job. Every later
-- step continues that trace, however long the job waits or often it retries.
ALTER TABLE jobs ADD COLUMN trace_parent text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE jobs DROP COLUMN trace_parent;
