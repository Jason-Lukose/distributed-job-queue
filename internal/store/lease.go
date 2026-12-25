package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// holdsLease is the guard on every change a worker makes. All parts matter:
// the token rejects a worker whose job was claimed again, the status rejects
// one whose job was cancelled, and the expiry rejects one that is late even if
// nobody has reclaimed the job yet. Use it with lockThenQuery, so the expiry
// is checked after any wait for the row. Arguments: $1 job ID, $2 fencing token.
const holdsLease = `id = $1 AND status = 'running' AND fencing_token = $2
	AND lease_expires_at > clock_timestamp()`

// Claim leases the named jobs to workerID and returns those it got. Jobs that
// are not due, or that someone else has already claimed, finished, or
// cancelled, are left out, which is what makes a repeated message harmless.
// Each claim uses an attempt and raises the job's fencing token.
func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration, ids []string) ([]Job, error) {
	// Locking in ID order means two workers claiming overlapping sets cannot
	// each hold a row the other needs.
	rows, err := s.pool.Query(ctx, `
		WITH due AS (
			SELECT id FROM jobs WHERE id = ANY($3::uuid[]) AND status = 'queued' AND run_at <= now()
			ORDER BY id FOR UPDATE
		), claimed AS (
			UPDATE jobs j SET status = 'running', attempt_count = attempt_count + 1,
				fencing_token = fencing_token + 1, lease_owner = $1,
				lease_expires_at = clock_timestamp() + $2::interval, updated_at = clock_timestamp()
			FROM due WHERE j.id = due.id
			RETURNING j.*
		), attempt AS (
			INSERT INTO job_attempts (job_id, fencing_token, worker_id)
			SELECT id, fencing_token, $1 FROM claimed
		)
		SELECT `+jobColumns+` FROM claimed`, workerID, lease, ids)
	if err != nil {
		return nil, fmt.Errorf("claim jobs: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, scanJob)
	if err != nil {
		return nil, fmt.Errorf("claim jobs: %w", err)
	}
	for _, j := range jobs {
		// Both times come from PostgreSQL; the claim has just set UpdatedAt.
		s.metrics.wait.WithLabelValues(j.Type).Observe(j.UpdatedAt.Sub(j.RunAt).Seconds())
	}
	return jobs, nil
}

// Heartbeat extends the lease. ErrStaleLease tells the worker to stop.
func (s *Store) Heartbeat(ctx context.Context, id string, token int64, lease time.Duration) error {
	_, err := lockThenQuery(ctx, s, pgx.RowTo[Status], id, `
		UPDATE jobs SET lease_expires_at = clock_timestamp() + $3::interval, updated_at = clock_timestamp()
		WHERE `+holdsLease+` RETURNING status`, id, token, lease)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	return nil
}

// Complete records success.
func (s *Store) Complete(ctx context.Context, id string, token int64) error {
	_, err := s.finish(ctx, "succeeded", "", `
		status = 'succeeded', finished_at = clock_timestamp(), last_error = ''`, id, token)
	return err
}

// Fail records an error. The job is queued again after backoff, or becomes
// dead if the error is permanent or no attempts are left.
func (s *Store) Fail(ctx context.Context, id string, token int64, msg string, permanent bool, backoff time.Duration) (Status, error) {
	outcome := "retryable_error"
	if permanent {
		outcome = "permanent_error"
	}
	return s.finish(ctx, outcome, msg, `
		status      = CASE WHEN $5 OR attempt_count >= max_attempts THEN 'dead' ELSE 'queued' END,
		finished_at = CASE WHEN $5 OR attempt_count >= max_attempts THEN clock_timestamp() END,
		run_at      = CASE WHEN $5 OR attempt_count >= max_attempts THEN run_at
		                   ELSE clock_timestamp() + $6::interval END,
		dispatch_at = clock_timestamp() + $6::interval, dispatch_count = 0,
		last_error  = $4`, id, token, permanent, backoff)
}

// Release gives a job back unfinished during a clean shutdown and refunds the
// attempt, so deployments cannot use up a healthy job's budget.
func (s *Store) Release(ctx context.Context, id string, token int64) error {
	_, err := s.finish(ctx, "released", "", `
		status = 'queued', attempt_count = attempt_count - 1, run_at = clock_timestamp(),
		dispatch_at = clock_timestamp(), dispatch_count = 0`, id, token)
	return err
}

// finish ends the current attempt: it applies the SET clause to the job,
// drops the lease and closes the attempt row, all in one transaction.
// Arguments: $1 job ID, $2 token, $3 outcome, $4 error, $5 onwards extra.
func (s *Store) finish(ctx context.Context, outcome, msg, set, id string, token int64, extra ...any) (Status, error) {
	args := append([]any{id, token, outcome, cleanError(msg)}, extra...)
	end, err := lockThenQuery(ctx, s, pgx.RowToStructByPos[struct {
		Type    string
		Status  Status
		Seconds float64
	}], id, `
		WITH job AS (
			UPDATE jobs SET lease_owner = NULL, lease_expires_at = NULL,
				updated_at = clock_timestamp(), `+set+`
			WHERE `+holdsLease+`
			RETURNING id, type, fencing_token, status
		), attempt AS (
			UPDATE job_attempts a SET outcome = $3, error = $4, finished_at = clock_timestamp()
			FROM job WHERE a.job_id = job.id AND a.fencing_token = job.fencing_token
			RETURNING extract(epoch FROM a.finished_at - a.started_at)::float8 AS seconds
		)
		SELECT type, status, COALESCE(seconds, 0) FROM job LEFT JOIN attempt ON true`, args...)
	if errors.Is(err, pgx.ErrNoRows) {
		s.metrics.stale.Inc()
		return "", ErrStaleLease
	}
	if err != nil {
		return "", fmt.Errorf("record %s: %w", outcome, err)
	}
	s.metrics.ended(end.Type, outcome, end.Status)
	s.metrics.run.WithLabelValues(end.Type, outcome).Observe(end.Seconds)
	return end.Status, nil
}

// Reap ends leases that expired, which is how a crashed worker's jobs come
// back. The lost attempt still counts, so a job that keeps crashing workers
// ends up dead instead of looping forever.
func (s *Store) Reap(ctx context.Context, limit int) (requeued, dead int, err error) {
	rows, err := s.pool.Query(ctx, `
		WITH expired AS (
			SELECT id FROM jobs WHERE status = 'running' AND lease_expires_at <= now()
			ORDER BY lease_expires_at LIMIT $1
			FOR UPDATE SKIP LOCKED
		), reaped AS (
			UPDATE jobs j SET lease_owner = NULL, lease_expires_at = NULL,
				status      = CASE WHEN attempt_count >= max_attempts THEN 'dead' ELSE 'queued' END,
				finished_at = CASE WHEN attempt_count >= max_attempts THEN clock_timestamp() END,
				run_at      = CASE WHEN attempt_count >= max_attempts THEN run_at ELSE clock_timestamp() END,
				dispatch_at = clock_timestamp(), dispatch_count = 0,
				last_error = 'lease expired', updated_at = clock_timestamp()
			FROM expired WHERE j.id = expired.id
			RETURNING j.id, j.type, j.fencing_token, j.status
		), attempt AS (
			UPDATE job_attempts a SET outcome = 'lease_expired', error = 'lease expired',
				finished_at = clock_timestamp()
			FROM reaped r WHERE a.job_id = r.id AND a.fencing_token = r.fencing_token
		)
		SELECT type, status FROM reaped`, limit)
	if err != nil {
		return 0, 0, fmt.Errorf("reap expired leases: %w", err)
	}
	type ended struct {
		Type   string
		Status Status
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ended])
	if err != nil {
		return 0, 0, fmt.Errorf("reap expired leases: %w", err)
	}
	for _, j := range jobs {
		s.metrics.ended(j.Type, "lease_expired", j.Status)
		if j.Status == StatusDead {
			dead++
		} else {
			requeued++
		}
	}
	return requeued, dead, nil
}
