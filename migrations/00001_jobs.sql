-- +goose Up
CREATE TABLE jobs (
    id                  uuid        PRIMARY KEY DEFAULT uuidv7(),
    tenant_id           text        NOT NULL CHECK (tenant_id <> ''),
    type                text        NOT NULL CHECK (type <> ''),
    payload             bytea       NOT NULL CHECK (octet_length(payload) <= 262144),
    idempotency_key     text        CHECK (idempotency_key <> ''),
    -- SHA-256 of type and payload, used to detect a reused key.
    request_hash        bytea       NOT NULL,
    -- 1 low, 2 normal, 3 high. Stored but not yet used for ordering: strict
    -- priority order would starve low-priority jobs (Q-16).
    priority            smallint    NOT NULL DEFAULT 2 CHECK (priority BETWEEN 1 AND 3),
    status              text        NOT NULL DEFAULT 'queued'
                        CHECK (status IN ('queued', 'running', 'succeeded', 'dead', 'cancelled')),
    attempt_count       integer     NOT NULL DEFAULT 0,
    max_attempts        integer     NOT NULL CHECK (max_attempts >= 1),
    -- Increases on every claim and never resets, even on replay.
    fencing_token       bigint      NOT NULL DEFAULT 0,
    run_at              timestamptz NOT NULL DEFAULT now(),
    timeout_ms          bigint      NOT NULL CHECK (timeout_ms > 0),
    lease_owner         text,
    lease_expires_at    timestamptz,
    last_error          text        NOT NULL DEFAULT '',
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz,

    CONSTRAINT attempts_within_budget CHECK (attempt_count BETWEEN 0 AND max_attempts),
    -- A lease exists exactly while the job is running.
    CONSTRAINT lease_only_while_running CHECK (
        (status = 'running') = (lease_owner IS NOT NULL)
        AND (status = 'running') = (lease_expires_at IS NOT NULL)
    ),
    CONSTRAINT finished_only_when_final CHECK (
        (status IN ('succeeded', 'dead', 'cancelled')) = (finished_at IS NOT NULL)
    )
);

CREATE UNIQUE INDEX jobs_idempotency ON jobs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE INDEX jobs_claimable ON jobs (run_at, id) WHERE status = 'queued';
CREATE INDEX jobs_expiring ON jobs (lease_expires_at) WHERE status = 'running';
CREATE INDEX jobs_by_tenant ON jobs (tenant_id, id DESC);

-- One row per claim. This is the job's error history and survives replay.
CREATE TABLE job_attempts (
    job_id        uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    fencing_token bigint      NOT NULL,
    worker_id     text        NOT NULL,
    outcome       text        NOT NULL DEFAULT 'running'
                  CHECK (outcome IN ('running', 'succeeded', 'retryable_error', 'permanent_error',
                                     'lease_expired', 'released', 'cancelled')),
    error         text        NOT NULL DEFAULT '',
    started_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    PRIMARY KEY (job_id, fencing_token),
    CONSTRAINT attempt_finished CHECK ((outcome = 'running') = (finished_at IS NULL))
);

-- +goose Down
DROP TABLE job_attempts;
DROP TABLE jobs;
