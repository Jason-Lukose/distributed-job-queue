package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// resendAfter is how long a queued job may go unclaimed after its first
// announcement before it is announced again. The wait doubles each time, so a
// long backlog does not fill Kafka with repeats.
const resendAfter = time.Minute

// maxDoublings caps that wait at 16 minutes, so that jobs do not sit for hours
// if Kafka loses a long backlog.
const maxDoublings = 4

// nextLook is when the scheduler should look at a job again, and NULL unless it
// is queued. It must match the index jobs_next_look exactly, and be compared with
// a time: PostgreSQL expects IS NOT NULL to match most rows and skips the index. Only queries that
// are meant to read the whole queue should use it; see migration 00007.
const nextLook = `(CASE WHEN status = 'queued' THEN dispatch_at END)`

// DispatchDue writes an outbox row for up to limit queued jobs that are due to
// be announced: delayed jobs, retries, replays, reaped jobs, and jobs whose
// earlier message seems lost. It returns how many it handled.
//
// Held jobs are only put off again: a message could not start them, and would
// delay those of other tenants. WakeHeld looks after them. They have a time at
// all so that a version without WakeHeld would announce them.
func (s *Store) DispatchDue(ctx context.Context, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH due AS (
			SELECT id, COALESCE(hold_rank > '-infinity', false) AS held
			FROM jobs WHERE `+nextLook+` <= now()
				-- Repeats are pointless while the last announcement is unsent.
				AND NOT EXISTS (SELECT 1 FROM outbox WHERE job_id = jobs.id)
			ORDER BY `+nextLook+` LIMIT $1
			FOR UPDATE SKIP LOCKED
		), announced AS (
			UPDATE jobs j SET dispatch_count = dispatch_count + 1,
				dispatch_at = clock_timestamp()
					+ $2::interval * power(2, CASE WHEN held THEN $3 ELSE least(dispatch_count, $3) END)
			FROM due WHERE j.id = due.id
			RETURNING j.id, held
		), sent AS (
			INSERT INTO outbox (job_id) SELECT id FROM announced WHERE NOT held
		)
		SELECT FROM announced`, limit, resendAfter, maxDoublings)
	if err != nil {
		return 0, fmt.Errorf("dispatch due jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// Announcement tells workers that a job may be ready.
type Announcement struct {
	JobID       string
	Priority    int16
	TraceParent string
}

// PublishOutbox passes up to limit waiting announcements to send and deletes
// them if it succeeds. Rows stay locked meanwhile, so several publishers share
// the work instead of repeating it.
//
// A crash after send but before the commit leaves the rows in place, and they
// are sent again: an announcement can be repeated, but never lost.
func (s *Store) PublishOutbox(ctx context.Context, limit int, send func(context.Context, []Announcement) error) (int, error) {
	var sent int
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT o.id, o.job_id::text, j.priority, j.trace_parent FROM outbox o JOIN jobs j ON j.id = o.job_id
			ORDER BY o.id LIMIT $1 FOR UPDATE OF o SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		var ids []int64
		var batch []Announcement
		var id int64
		var a Announcement
		if _, err := pgx.ForEachRow(rows, []any{&id, &a.JobID, &a.Priority, &a.TraceParent}, func() error {
			ids, batch = append(ids, id), append(batch, a)
			return nil
		}); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		if err := send(ctx, batch); err != nil {
			return err
		}
		sent = len(ids)
		_, err = tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("publish outbox: %w", err)
	}
	return sent, nil
}
