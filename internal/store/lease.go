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

// heldFor is how long a held job may wait before it is announced again without
// having been woken. This only matters if waking failed, or after a return to a
// version that does not know about held jobs.
const heldFor = resendAfter << maxDoublings

// Claim leases the named jobs to workerID and returns those it got. Jobs that
// are not due, or that someone else has already claimed, finished, or
// cancelled, are left out, which is what makes a repeated message harmless.
// Each claim uses an attempt and raises the job's fencing token.
//
// Jobs beyond their tenant's running limit are held instead: they stay queued,
// use no attempt, and are announced again when there is a place.
func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration, ids []string) ([]Job, error) {
	batch := &pgx.Batch{} // pgx runs a batch as one transaction
	// Claims for one tenant take turns, or two could each see the last free
	// place. This must be a statement of its own: the next one then sees what
	// the previous holder did. Locking in order prevents deadlocks.
	batch.Queue(`
		SELECT pg_advisory_xact_lock($1, tenant) FROM (
			SELECT DISTINCT hashtext(tenant_id) AS tenant FROM jobs
			WHERE id = ANY($2::uuid[]) AND status = 'queued' ORDER BY tenant)`, tenantLock, ids)
	// A job gets a place only if no other has waited longer. Without that, a
	// stream of new jobs could keep the held ones out.
	batch.Queue(`
		WITH due AS (
			SELECT id, tenant_id, COALESCE(hold_rank, `+holdRank+`) AS place,
				hold_rank IS NOT NULL AS was_held
			FROM jobs WHERE id = ANY($3::uuid[]) AND status = 'queued' AND run_at <= now()
			-- In ID order, so that two workers claiming overlapping sets cannot
			-- each hold a row the other needs.
			ORDER BY id FOR UPDATE
		), room AS (
			SELECT d.tenant_id, COALESCE(t.max_running, $4)
				- (SELECT count(*) FROM jobs WHERE tenant_id = d.tenant_id AND status = 'running') AS places,
				(SELECT min(hold_rank) FROM jobs WHERE tenant_id = d.tenant_id AND `+isHeld+`
					AND id <> ALL($3::uuid[])) AS first_held
			FROM (SELECT DISTINCT tenant_id FROM due) d LEFT JOIN tenants t USING (tenant_id)
		), decided AS (
			SELECT id, was_held, (place <= first_held) IS NOT FALSE
				AND row_number() OVER (PARTITION BY tenant_id ORDER BY place, id) <= places AS fits
			FROM due JOIN room USING (tenant_id)
		), held AS (
			UPDATE jobs j SET hold_rank = `+holdRank+`, updated_at = clock_timestamp(),
				dispatch_at = clock_timestamp() + $5::interval
			FROM decided d WHERE j.id = d.id AND NOT d.fits
		), claimed AS (
			UPDATE jobs j SET status = 'running', attempt_count = attempt_count + 1,
				fencing_token = fencing_token + 1, lease_owner = $1,
				lease_expires_at = clock_timestamp() + $2::interval, updated_at = clock_timestamp(),
				hold_rank = NULL
			FROM decided d WHERE j.id = d.id AND d.fits
			RETURNING j.*, d.was_held
		), attempt AS (
			-- Not the default time, which is from before the wait for the lock.
			INSERT INTO job_attempts (job_id, fencing_token, worker_id, started_at)
			SELECT id, fencing_token, $1, clock_timestamp() FROM claimed
		)
		SELECT `+jobColumns+`, was_held FROM claimed`, workerID, lease, ids, s.limits.MaxRunning, heldFor)
	br := s.pool.SendBatch(ctx, batch)
	_, err := br.Exec()
	var jobs []Job
	var wasHeld []bool
	if err == nil {
		var rows pgx.Rows
		if rows, err = br.Query(); err == nil {
			jobs, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) {
				var held bool
				j, err := scanJobAnd(row, &held)
				wasHeld = append(wasHeld, held)
				return j, err
			})
		}
	}
	// The transaction commits here, so this error must not be ignored.
	if closeErr := br.Close(); closeErr != nil {
		err = closeErr
	}
	if err != nil {
		return nil, fmt.Errorf("claim jobs: %w", err)
	}
	for i, j := range jobs {
		if !wasHeld[i] {
			// Both times come from PostgreSQL; the claim has just set UpdatedAt.
			s.metrics.wait.WithLabelValues(j.Type, priorityNames[j.Priority]).Observe(j.UpdatedAt.Sub(j.RunAt).Seconds())
		}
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
// drops the lease, closes the attempt row, and wakes the tenant's next held
// job, all in one transaction.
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
			RETURNING id, tenant_id, type, fencing_token, status
		), next AS (
			SELECT id FROM jobs WHERE tenant_id = (SELECT tenant_id FROM job) AND `+isHeld+` AND run_at <= now()
			ORDER BY hold_rank LIMIT 1 FOR UPDATE SKIP LOCKED
		), `+wake+`, attempt AS (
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
