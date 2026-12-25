-- +goose Up

-- As in 00003: do not make job traffic wait behind this change.
SET LOCAL lock_timeout = '2s';

-- Set while a job is held because its tenant runs as many jobs as it may.
-- Held jobs start in this order. '-infinity' means that the job has been
-- announced again and goes ahead of all others.
ALTER TABLE jobs ADD COLUMN hold_rank timestamptz;

-- One row for each tenant that has submitted a job or has limits of its own.
CREATE TABLE tenants (
    tenant_id   text             PRIMARY KEY,
    -- NULL means the default, which is a setting of the services.
    max_running integer          CHECK (max_running >= 1),
    submit_rate integer          CHECK (submit_rate >= 1), -- per second
    -- Submissions the tenant could make at refilled_at without waiting.
    tokens      double precision NOT NULL DEFAULT 0,
    refilled_at timestamptz      NOT NULL DEFAULT 'epoch'
);

-- +goose Down
DROP TABLE tenants;
ALTER TABLE jobs DROP COLUMN hold_rank;
