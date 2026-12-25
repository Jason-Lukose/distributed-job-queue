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

// DispatchDue writes an outbox row for up to limit queued jobs that are due to
// be announced: delayed jobs, retries, replays, reaped jobs, and jobs whose
// earlier message seems lost. It returns how many it announced.
func (s *Store) DispatchDue(ctx context.Context, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH due AS (
			SELECT id FROM jobs WHERE status = 'queued' AND dispatch_at <= now()
				-- Repeats are pointless while the last announcement is unsent.
				AND NOT EXISTS (SELECT 1 FROM outbox WHERE job_id = jobs.id)
			ORDER BY dispatch_at LIMIT $1
			FOR UPDATE SKIP LOCKED
		), announced AS (
			UPDATE jobs j SET dispatch_count = dispatch_count + 1,
				dispatch_at = clock_timestamp() + $2::interval * power(2, least(dispatch_count, $3))
			FROM due WHERE j.id = due.id
			RETURNING j.id
		)
		INSERT INTO outbox (job_id) SELECT id FROM announced`, limit, resendAfter, maxDoublings)
	if err != nil {
		return 0, fmt.Errorf("dispatch due jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// PublishOutbox passes up to limit waiting announcements to send and deletes
// them if it succeeds. Rows stay locked meanwhile, so several publishers share
// the work instead of repeating it.
//
// A crash after send but before the commit leaves the rows in place, and they
// are sent again: an announcement can be repeated, but never lost.
func (s *Store) PublishOutbox(ctx context.Context, limit int, send func(ctx context.Context, jobIDs []string) error) (int, error) {
	var sent int
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, job_id::text FROM outbox ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		var ids []int64
		var jobIDs []string
		var id int64
		var jobID string
		if _, err := pgx.ForEachRow(rows, []any{&id, &jobID}, func() error {
			ids, jobIDs = append(ids, id), append(jobIDs, jobID)
			return nil
		}); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		if err := send(ctx, jobIDs); err != nil {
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
