package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrTooFast means the tenant is submitting faster than its limit. Nothing was
// stored.
var ErrTooFast = errors.New("tenant is over its submission rate")

// Limits apply to every tenant without a value of its own in the tenants table.
// Zero means no limit.
type Limits struct {
	MaxRunning int32
	SubmitRate int32 // per second
}

// burstSeconds is how many seconds' worth of submissions a tenant that has been
// quiet may make at once.
const burstSeconds = 2

const unlimited = math.MaxInt32

// WithLimits sets the default limits. Call it before using the Store.
func (s *Store) WithLimits(l Limits) *Store {
	if l.MaxRunning == 0 {
		l.MaxRunning = unlimited
	}
	if l.SubmitRate == 0 {
		l.SubmitRate = unlimited
	}
	s.limits = l
	return s
}

// tenantLock is the first half of an advisory lock key; the second is a hash of
// the tenant. Two tenants with the same hash only wait for each other a little.
// PostgreSQL keeps these apart from locks with a single key, such as the
// scheduler's.
const tenantLock = 0x6a6f6273 // "jobs"

// holdRank places a job among its tenant's held jobs: by due time, with a
// handicap for lower priorities. A lower priority waits longer, but newer jobs
// cannot pass it for ever.
const holdRank = `(run_at + CASE priority WHEN 3 THEN interval '0' WHEN 2 THEN interval '1 minute'
	ELSE interval '5 minutes' END)`

// isHeld matches jobs that wait for a place, using the index jobs_held. A job
// that was announced again has a place in prospect and does not count.
const isHeld = `status = 'queued' AND hold_rank > '-infinity'`

// isComing matches jobs that were woken and are on their way to a worker. One
// that failed and waits to be retried is not.
const isComing = `status = 'queued' AND hold_rank = '-infinity' AND run_at <= now()`

// coming counts those of the tenant in room.
const coming = `(SELECT count(*) FROM jobs WHERE tenant_id = room.tenant_id AND ` + isComing + `)`

// promise is how long a woken job keeps its place from more urgent ones. If
// there were no such time, those could take every place before a low job, whose
// queue is slower, ever arrived.
const promise = 5 * time.Second

// wake announces the held jobs in a CTE named next, which must have locked them.
var wake = fmt.Sprintf(`woken AS (
		UPDATE jobs j SET hold_rank = '-infinity', updated_at = clock_timestamp(),
			dispatch_at = clock_timestamp() + interval '%d seconds', dispatch_count = 1
		FROM next WHERE j.id = next.id
		RETURNING j.id
	), announcement AS (
		INSERT INTO outbox (job_id) SELECT id FROM woken
	)`, int(resendAfter.Seconds()))

// takeToken uses up one submission of the tenant's rate, or returns ErrTooFast.
//
// It commits by itself, before the job is stored, so that the tenant's
// submissions wait for each other only briefly. It does not wait for the disk:
// if PostgreSQL crashed, the last few tokens might be available again.
func (s *Store) takeToken(ctx context.Context, tenantID string) error {
	batch := &pgx.Batch{} // pgx runs a batch as one transaction
	batch.Queue(`SELECT set_config('synchronous_commit', 'off', true)`)
	// The row's lock makes API replicas share one count. On a conflict, SET and
	// WHERE see the row as the previous holder left it.
	batch.Queue(`
		INSERT INTO tenants AS t (tenant_id, tokens, refilled_at)
		VALUES ($1, $2::float8 * $3 - 1, clock_timestamp())
		ON CONFLICT (tenant_id) DO UPDATE SET refilled_at = clock_timestamp(), tokens = -1 + `+available+`
		WHERE `+available+` >= 1`, tenantID, s.limits.SubmitRate, burstSeconds)
	br := s.pool.SendBatch(ctx, batch)
	_, err := br.Exec()
	var tag pgconn.CommandTag
	if err == nil {
		tag, err = br.Exec()
	}
	if closeErr := br.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("check submission rate: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrTooFast
	}
	return nil
}

// available is how many submissions a tenant may make now. Arguments: $2 default
// rate, $3 seconds of burst.
const available = `least(COALESCE(t.submit_rate, $2)::float8 * $3, t.tokens +
	COALESCE(t.submit_rate, $2) * greatest(0, extract(epoch FROM clock_timestamp() - t.refilled_at))::float8)`

// WakeHeld announces held jobs of tenants that have places free, up to limit,
// and returns how many. Usually the end of a job wakes the next one. This finds
// the rest: a cancelled or reaped job, a raised limit, or a job that was held
// at the moment the last one ended.
func (s *Store) WakeHeld(ctx context.Context, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH RECURSIVE holding AS (
			-- One index lookup for each tenant, however many jobs it has.
			(SELECT tenant_id FROM jobs WHERE `+isHeld+` ORDER BY tenant_id LIMIT 1)
			UNION ALL
			SELECT (SELECT tenant_id FROM jobs WHERE `+isHeld+` AND tenant_id > h.tenant_id
				ORDER BY tenant_id LIMIT 1)
			FROM holding h WHERE h.tenant_id IS NOT NULL
		), room AS (
			SELECT h.tenant_id, COALESCE(t.max_running, $1)
				- (SELECT count(*) FROM jobs WHERE tenant_id = h.tenant_id AND status = 'running') AS places
			FROM holding h LEFT JOIN tenants t USING (tenant_id) WHERE h.tenant_id IS NOT NULL
		), usual AS (
			SELECT j.id FROM room CROSS JOIN LATERAL (
				SELECT id FROM jobs WHERE tenant_id = room.tenant_id AND `+isHeld+` AND run_at <= now()
				ORDER BY hold_rank LIMIT greatest(places - `+coming+`, 0)
				FOR UPDATE SKIP LOCKED) j
		), urgent AS (
			-- The free places are promised to jobs that are still in a slow queue.
			-- Those of lower priority must not keep more urgent jobs waiting. This
			-- may announce more jobs than there are places; the claim holds the rest.
			SELECT j.id FROM room CROSS JOIN (VALUES (2), (3)) p (priority) CROSS JOIN LATERAL (
				SELECT id FROM jobs WHERE tenant_id = room.tenant_id AND `+isHeld+` AND run_at <= now()
					AND priority = p.priority
				ORDER BY hold_rank LIMIT greatest(places - `+coming+`
					+ (SELECT count(*) FROM jobs WHERE tenant_id = room.tenant_id AND `+isComing+`
						AND priority < p.priority AND updated_at < now() - $3::interval), 0)
				FOR UPDATE SKIP LOCKED) j
			WHERE places <= `+coming+`
		), next AS (
			SELECT id FROM (SELECT id FROM usual UNION ALL SELECT id FROM urgent) LIMIT $2
		), `+wake+`
		SELECT FROM woken`, s.limits.MaxRunning, limit, promise)
	if err != nil {
		return 0, fmt.Errorf("wake held jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
