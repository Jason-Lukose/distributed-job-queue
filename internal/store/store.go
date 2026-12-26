// Package store holds every job state transition. PostgreSQL is the source of
// truth, so each transition is one guarded statement or transaction: it either
// applies completely or, if the job has moved on, not at all.
//
// All lease and due times come from the PostgreSQL clock. Workers' clocks can
// disagree with each other, but every comparison here uses the same one.
package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Status is where a job is in its life.
type Status string

// Job statuses. A job waiting to be retried is queued with a future RunAt.
const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusDead      Status = "dead"
	StatusCancelled Status = "cancelled"
)

// Errors callers are expected to handle.
var (
	ErrNotFound = errors.New("job not found")
	// ErrIdempotencyConflict means the key was used with other content.
	ErrIdempotencyConflict = errors.New("idempotency key already used with a different type or payload")
	// ErrWrongState means the job's current status does not allow the change.
	ErrWrongState = errors.New("job status does not allow this")
	// ErrStaleLease means the caller no longer holds the job: its token is
	// old, its lease expired, or the job was cancelled.
	ErrStaleLease = errors.New("lease no longer held")
)

const maxErrorBytes = 2048

// Job is one row of the jobs table.
type Job struct {
	ID           string
	TenantID     string
	Type         string
	Payload      []byte
	Priority     int16
	Status       Status
	AttemptCount int32
	MaxAttempts  int32
	FencingToken int64
	RunAt        time.Time
	Timeout      time.Duration
	CreatedAt    time.Time
	UpdatedAt    time.Time
	FinishedAt   *time.Time
	LastError    string
	// TraceParent continues the trace of the request that submitted the job.
	TraceParent string
}

// Attempt records one claim of a job.
type Attempt struct {
	FencingToken int64
	WorkerID     string
	Outcome      string
	Error        string
	StartedAt    time.Time
	FinishedAt   *time.Time
}

// NewJob is a job to submit. The caller has already validated it.
type NewJob struct {
	TenantID       string
	Type           string
	Payload        []byte
	IdempotencyKey string // empty means no deduplication
	Priority       int16
	MaxAttempts    int32
	RunAt          *time.Time // nil means now
	Timeout        time.Duration
	TraceParent    string // W3C trace context, or empty
}

// Store runs job transitions against PostgreSQL. It is also a
// prometheus.Collector that reports them.
type Store struct {
	pool    *pgxpool.Pool
	metrics metrics
	limits  Limits
}

// New returns a Store that uses pool and limits no tenant; see WithLimits.
func New(pool *pgxpool.Pool) *Store {
	return (&Store{pool: pool, metrics: newMetrics()}).WithLimits(Limits{})
}

// Ping reports whether PostgreSQL is reachable.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

const jobColumns = `id::text, tenant_id, type, payload, priority, status, attempt_count,
	max_attempts, fencing_token, run_at, timeout_ms, created_at, updated_at, finished_at, last_error, trace_parent`

func scanJob(row pgx.CollectableRow) (Job, error) { return scanJobAnd(row) }

// scanJobAnd reads jobColumns and then further columns into extra.
func scanJobAnd(row pgx.CollectableRow, extra ...any) (Job, error) {
	var j Job
	var timeoutMS int64
	err := row.Scan(append([]any{
		&j.ID, &j.TenantID, &j.Type, &j.Payload, &j.Priority, &j.Status, &j.AttemptCount,
		&j.MaxAttempts, &j.FencingToken, &j.RunAt, &timeoutMS, &j.CreatedAt, &j.UpdatedAt,
		&j.FinishedAt, &j.LastError, &j.TraceParent,
	}, extra...)...)
	j.Timeout = time.Duration(timeoutMS) * time.Millisecond
	return j, err
}

func (s *Store) queryJob(ctx context.Context, sql string, args ...any) (Job, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return Job{}, err
	}
	return pgx.CollectExactlyOneRow(rows, scanJob)
}

// lockThenQuery locks a job's row and then runs sql, which must return one row.
// Both run in one transaction and one network round trip.
//
// The separate lock matters. A statement sees the database as it was when the
// statement started. If it waits for a row lock midway, the rest of it is out
// of date: it misses an attempt row that the lock holder has just inserted,
// and does not notice a lease that expired during the wait. Waiting first means
// sql starts with a fresh view.
func lockThenQuery[T any](ctx context.Context, s *Store, scan pgx.RowToFunc[T], id, sql string, args ...any) (T, error) {
	var result T
	batch := &pgx.Batch{} // pgx runs a batch as one transaction
	batch.Queue(`SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, id)
	batch.Queue(sql, args...)
	br := s.pool.SendBatch(ctx, batch)
	_, err := br.Exec()
	if err == nil {
		var rows pgx.Rows
		if rows, err = br.Query(); err == nil {
			result, err = pgx.CollectExactlyOneRow(rows, scan)
		}
	}
	// The transaction commits here, so this error must not be ignored.
	if closeErr := br.Close(); closeErr != nil {
		err = closeErr
	}
	return result, err
}

// requestHash covers the type and payload. The type's length is included so
// that ("ab", "c") and ("a", "bc") differ.
func requestHash(jobType string, payload []byte) []byte {
	h := sha256.New()
	_ = binary.Write(h, binary.BigEndian, uint64(len(jobType)))
	h.Write([]byte(jobType))
	h.Write(payload)
	return h.Sum(nil)
}

// Submit stores a job and, if it can run now, its outbox row, in one statement
// and so one transaction. A delayed job gets its row from DispatchDue when it
// is due. A job whose tenant already has held jobs joins them at once: sending
// it to Kafka only to be refused would delay the other tenants' messages there.
//
// When Submit returns nil the job is committed. If the tenant
// already used the idempotency key, it returns the original job and true, even
// if the tenant is over its rate.
func (s *Store) Submit(ctx context.Context, n NewJob) (Job, bool, error) {
	hash := requestHash(n.Type, n.Payload)
	payload := n.Payload
	if payload == nil {
		payload = []byte{}
	}
	var key *string
	if n.IdempotencyKey != "" {
		key = &n.IdempotencyKey
	}

	err := s.takeToken(ctx, n.TenantID)
	if errors.Is(err, ErrTooFast) {
		if key != nil {
			job, findErr := s.original(ctx, n, hash)
			if findErr == nil || !errors.Is(findErr, ErrNotFound) {
				return job, findErr == nil, findErr
			}
		}
		s.metrics.submitted.WithLabelValues(n.Type, "too_fast").Inc()
	}
	if err != nil {
		return Job{}, false, err
	}

	// A concurrent insert of the same key makes this statement wait for the
	// other to commit, so the SELECT below is certain to see that row.
	job, err := s.queryJob(ctx, `
		WITH new AS (
			SELECT COALESCE($8::timestamptz, now()) AS run_at, $6::smallint AS priority,
				COALESCE($8::timestamptz, now()) > now() AS delayed,
				EXISTS (SELECT 1 FROM jobs WHERE tenant_id = $1 AND `+isHeld+`) AS behind
		), job AS (
			INSERT INTO jobs (tenant_id, type, payload, idempotency_key, request_hash,
			                  priority, max_attempts, run_at, timeout_ms, trace_parent,
			                  dispatch_at, dispatch_count, hold_rank)
			SELECT $1, $2, $3, $4, $5, priority, $7, run_at, $9, $11,
			       CASE WHEN delayed THEN run_at WHEN behind THEN now() + $12::interval ELSE now() + $10::interval END,
			       CASE WHEN delayed THEN 0 ELSE 1 END,
			       CASE WHEN behind AND NOT delayed THEN `+holdRank+` END
			FROM new
			ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING *
		), announcement AS (
			INSERT INTO outbox (job_id) SELECT id FROM job WHERE run_at <= now() AND hold_rank IS NULL
		)
		SELECT `+jobColumns+` FROM job`,
		n.TenantID, n.Type, payload, key, hash, n.Priority, n.MaxAttempts, n.RunAt, n.Timeout.Milliseconds(), resendAfter, n.TraceParent, heldFor)
	if err == nil {
		s.metrics.submitted.WithLabelValues(job.Type, "accepted").Inc()
		return job, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Job{}, false, fmt.Errorf("insert job: %w", err)
	}

	job, err = s.original(ctx, n, hash)
	if errors.Is(err, ErrNotFound) {
		return Job{}, false, ErrIdempotencyConflict
	}
	return job, err == nil, err
}

// original returns the job that an earlier submission with the same key and
// content created.
func (s *Store) original(ctx context.Context, n NewJob, hash []byte) (Job, error) {
	job, err := s.queryJob(ctx, `SELECT `+jobColumns+` FROM jobs
		WHERE tenant_id = $1 AND idempotency_key = $2 AND request_hash = $3`, n.TenantID, n.IdempotencyKey, hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("read original job: %w", err)
	}
	s.metrics.submitted.WithLabelValues(job.Type, "duplicate").Inc()
	return job, nil
}

// Get returns one of the tenant's jobs.
func (s *Store) Get(ctx context.Context, tenantID, id string) (Job, error) {
	job, err := s.queryJob(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1 AND tenant_id = $2`, id, tenantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("get job: %w", err)
	}
	return job, nil
}

// Attempts returns a job's history, oldest first.
func (s *Store) Attempts(ctx context.Context, id string) ([]Attempt, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT fencing_token, worker_id, outcome, error, started_at, finished_at
		FROM job_attempts WHERE job_id = $1 ORDER BY fencing_token`, id)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	attempts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Attempt])
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	return attempts, nil
}

// List returns up to limit of the tenant's jobs, newest first and without
// payloads. An empty status means all; beforeID continues an earlier page.
func (s *Store) List(ctx context.Context, tenantID string, status Status, beforeID string, limit int) ([]Job, error) {
	var before *string
	if beforeID != "" {
		before = &beforeID
	}
	// Job IDs are UUIDv7, so ordering by ID is ordering by creation time.
	rows, err := s.pool.Query(ctx, `
		SELECT `+strings.Replace(jobColumns, "payload", "''::bytea", 1)+` FROM jobs
		WHERE tenant_id = $1 AND ($2 = '' OR status = $2) AND ($3::uuid IS NULL OR id < $3::uuid)
		ORDER BY id DESC LIMIT $4`, tenantID, string(status), before, limit)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, scanJob)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return jobs, nil
}

// Cancel moves a queued or running job to cancelled. That removes any lease,
// so the worker's later result is rejected. Cancelling twice is harmless.
func (s *Store) Cancel(ctx context.Context, tenantID, id string) (Job, error) {
	// First, so that nobody can lock another tenant's job. A job's tenant never
	// changes.
	if _, err := s.Get(ctx, tenantID, id); err != nil {
		return Job{}, err
	}
	job, err := lockThenQuery(ctx, s, scanJob, id, `
		WITH cancelled AS (
			UPDATE jobs SET status = 'cancelled', lease_owner = NULL, lease_expires_at = NULL,
				finished_at = clock_timestamp(), updated_at = clock_timestamp()
			WHERE id = $1 AND tenant_id = $2 AND status IN ('queued', 'running')
			RETURNING *
		), attempt AS (
			UPDATE job_attempts a SET outcome = 'cancelled', finished_at = clock_timestamp()
			FROM cancelled c
			WHERE a.job_id = c.id AND a.fencing_token = c.fencing_token AND a.outcome = 'running'
		)
		SELECT `+jobColumns+` FROM cancelled`, id, tenantID)
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Job{}, fmt.Errorf("cancel job: %w", err)
	}
	job, err = s.Get(ctx, tenantID, id)
	if err != nil {
		return Job{}, err
	}
	if job.Status != StatusCancelled {
		return Job{}, fmt.Errorf("%w: cannot cancel a %s job", ErrWrongState, job.Status)
	}
	return job, nil
}

// Replay returns a dead job to the queue with a fresh attempt budget. The
// fencing token is not reset: a worker from before must stay locked out.
func (s *Store) Replay(ctx context.Context, tenantID, id string) (Job, error) {
	job, err := s.queryJob(ctx, `
		UPDATE jobs SET status = 'queued', attempt_count = 0, run_at = clock_timestamp(),
			dispatch_at = clock_timestamp(), dispatch_count = 0, finished_at = NULL, updated_at = clock_timestamp()
		WHERE id = $1 AND tenant_id = $2 AND status = 'dead'
		RETURNING `+jobColumns, id, tenantID)
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Job{}, fmt.Errorf("replay job: %w", err)
	}
	job, err = s.Get(ctx, tenantID, id)
	if err != nil {
		return Job{}, err
	}
	return Job{}, fmt.Errorf("%w: only dead jobs can be retried, this one is %s", ErrWrongState, job.Status)
}

// cleanError makes a message safe to store: PostgreSQL text rejects invalid
// UTF-8 and NUL, and a failure to record a failure would strand the job.
func cleanError(msg string) string {
	msg = strings.ReplaceAll(strings.ToValidUTF8(msg, "?"), "\x00", "?")
	if len(msg) > maxErrorBytes {
		msg = strings.ToValidUTF8(msg[:maxErrorBytes], "")
	}
	return msg
}
