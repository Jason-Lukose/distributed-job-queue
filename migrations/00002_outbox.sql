-- +goose Up

-- Announcements waiting to be sent to Kafka. A row is written in the same
-- transaction as the change it announces, and deleted once Kafka has it.
CREATE TABLE outbox (
    id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id     uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX outbox_by_job ON outbox (job_id);

ALTER TABLE jobs
    -- When the scheduler should next announce this job, if it is still queued.
    -- After an announcement this moves into the future, so a lost Kafka
    -- message is noticed and sent again.
    ADD COLUMN dispatch_at    timestamptz NOT NULL DEFAULT now(),
    -- Announcements since the job was last queued. Each one doubles the wait.
    ADD COLUMN dispatch_count integer     NOT NULL DEFAULT 0;

UPDATE jobs SET dispatch_at = run_at WHERE status = 'queued';

CREATE INDEX jobs_to_dispatch ON jobs (dispatch_at) WHERE status = 'queued';
-- Workers now claim jobs by ID instead of searching for due ones.
DROP INDEX jobs_claimable;

-- +goose Down
CREATE INDEX jobs_claimable ON jobs (run_at, id) WHERE status = 'queued';
DROP INDEX jobs_to_dispatch;
ALTER TABLE jobs DROP COLUMN dispatch_count, DROP COLUMN dispatch_at;
DROP TABLE outbox;
