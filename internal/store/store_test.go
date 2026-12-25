package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

func TestScalerLoginSeesOnlyStatus(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	// Logins are shared by every database on the server, so use a unique name.
	login := fmt.Sprintf("Scaler-%d", rand.Uint64())
	name := pgx.Identifier{login}.Sanitize()
	exec := func(sql string) {
		t.Helper()
		if _, err := s.pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE ROLE " + name)
	defer exec("DROP ROLE " + name)
	defer exec("DROP OWNED BY " + name)
	wantErr(t, GrantScaler(ctx, s.pool, login), nil)
	for sql, allowed := range map[string]bool{
		"SELECT count(*) FROM jobs WHERE status = 'running'": true,
		"SELECT payload FROM jobs":                           false,
		"SELECT tenant_id FROM jobs":                         false,
		"DELETE FROM jobs":                                   false,
		"SELECT * FROM outbox":                               false,
	} {
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+name); err != nil {
				t.Fatal(err)
			}
			_, err := tx.Exec(ctx, sql)
			return err
		})
		if (err == nil) != allowed {
			t.Errorf("%s: err %v, want allowed=%v", sql, err, allowed)
		}
	}
}

const longLease = time.Minute

func newStore(t *testing.T) *Store {
	t.Helper()
	pool := testdb.New(t)
	if err := Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return New(pool)
}

func newJob(opts ...func(*NewJob)) NewJob {
	n := NewJob{
		TenantID: "acme", Type: "checksum", Payload: []byte("data"),
		Priority: 2, MaxAttempts: 3, Timeout: time.Minute,
	}
	for _, o := range opts {
		o(&n)
	}
	return n
}

func attempts(n int32) func(*NewJob) { return func(j *NewJob) { j.MaxAttempts = n } }

func submit(t *testing.T, s *Store, n NewJob) Job {
	t.Helper()
	job, _, err := s.Submit(context.Background(), n)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// claimOne claims the only queued job.
func claimOne(t *testing.T, s *Store, worker string) Job {
	t.Helper()
	jobs, err := s.Claim(context.Background(), worker, longLease, queued(t, s))
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func queued(t *testing.T, s *Store) []string {
	t.Helper()
	return column[string](t, s, `SELECT id::text FROM jobs WHERE status = 'queued' ORDER BY id`)
}

func outbox(t *testing.T, s *Store) []string {
	t.Helper()
	return column[string](t, s, `SELECT job_id::text FROM outbox ORDER BY id`)
}

func column[T any](t *testing.T, s *Store, sql string, args ...any) []T {
	t.Helper()
	rows, err := s.pool.Query(context.Background(), sql, args...)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[T])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// expireLease moves a lease into the past, which is what a paused or crashed
// worker looks like to PostgreSQL, without making the test wait.
func expireLease(t *testing.T, s *Store, id string) {
	t.Helper()
	exec(t, s.pool, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
}

func makeDue(t *testing.T, s *Store, id string) {
	t.Helper()
	exec(t, s.pool, `UPDATE jobs SET run_at = now() WHERE id = $1`, id)
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func get(t *testing.T, s *Store, id string) Job {
	t.Helper()
	job, err := s.Get(context.Background(), "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func outcomes(t *testing.T, s *Store, id string) string {
	t.Helper()
	list, err := s.Attempts(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, a := range list {
		out = append(out, a.Outcome)
	}
	return strings.Join(out, ",")
}

func wantErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got error %v, want %v", got, want)
	}
}

func TestMigrationsUpDownUp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.New(t)
	p, closeDB, err := migrator(pool)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB()
	if _, err := p.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DownTo(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Up(ctx); err != nil {
		t.Fatal(err)
	}

	s := New(pool)
	job := submit(t, s, newJob())
	for name, sql := range map[string]string{
		"unknown status":        `UPDATE jobs SET status = 'lost' WHERE id = $1`,
		"running without lease": `UPDATE jobs SET status = 'running' WHERE id = $1`,
		"final without time":    `UPDATE jobs SET status = 'dead' WHERE id = $1`,
		"over budget":           `UPDATE jobs SET attempt_count = 99 WHERE id = $1`,
	} {
		if _, err := pool.Exec(ctx, sql, job.ID); err == nil {
			t.Errorf("%s: the schema accepted an invalid row", name)
		}
	}
}

// A migration that waits for a busy table must not make job traffic wait too.
func TestMigrationYieldsToTraffic(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s := newStore(t)
	p, closeDB, err := migrator(s.pool)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB()
	if _, err := p.DownTo(ctx, 2); err != nil {
		t.Fatal(err)
	}
	// The publisher holds a transaction like this one while Kafka is slow.
	busy, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Rollback(context.WithoutCancel(ctx)) }() // or a failure here would hang
	if _, err := busy.Exec(ctx, "SELECT FROM jobs"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- Migrate(ctx, s.pool) }()
	var slowest time.Duration
	for began := time.Now(); time.Since(began) < 7*time.Second; time.Sleep(10 * time.Millisecond) {
		start := time.Now()
		if _, err := s.pool.Exec(ctx, "SELECT FROM jobs"); err != nil {
			t.Fatal(err)
		}
		slowest = max(slowest, time.Since(start))
	}
	if slowest < 500*time.Millisecond || slowest > 4*time.Second {
		t.Errorf("traffic waited %s, want about 2s: the lock timeout", slowest)
	}
	if err := busy.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Errorf("migration did not finish once the table was free: %v", err)
	}
}

func TestSubmitConcurrentSameKeyCreatesOneJob(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	const n = 50
	var wg sync.WaitGroup
	ids, dup := make([]string, n), make([]bool, n)
	for i := range n {
		wg.Go(func() {
			job, d, err := s.Submit(context.Background(), newJob(func(j *NewJob) { j.IdempotencyKey = "k1" }))
			if err != nil {
				t.Error(err)
				return
			}
			ids[i], dup[i] = job.ID, d
		})
	}
	wg.Wait()
	created := 0
	for i := range n {
		if ids[i] != ids[0] {
			t.Fatalf("two job IDs for one key: %s and %s", ids[0], ids[i])
		}
		if !dup[i] {
			created++
		}
	}
	jobs, err := s.List(context.Background(), "acme", "", "", 100)
	if err != nil {
		t.Fatal(err)
	}
	if created != 1 || len(jobs) != 1 {
		t.Fatalf("created=%d rows=%d, want 1 and 1", created, len(jobs))
	}
}

func TestSubmitIdempotencyRules(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	keyed := func(o ...func(*NewJob)) NewJob {
		return newJob(append([]func(*NewJob){func(j *NewJob) { j.IdempotencyKey = "k" }}, o...)...)
	}
	first := submit(t, s, keyed())

	_, _, err := s.Submit(ctx, keyed(func(j *NewJob) { j.Payload = []byte("other") }))
	wantErr(t, err, ErrIdempotencyConflict)
	_, _, err = s.Submit(ctx, keyed(func(j *NewJob) { j.Type = "flaky" }))
	wantErr(t, err, ErrIdempotencyConflict)

	later := time.Now().Add(time.Hour)
	if same := submit(t, s, keyed(func(j *NewJob) { j.RunAt = &later })); same.ID != first.ID {
		t.Error("a different run time should still match the original job")
	}
	if other := submit(t, s, keyed(func(j *NewJob) { j.TenantID = "globex" })); other.ID == first.ID {
		t.Error("tenants must not share keys")
	}
	if a, b := submit(t, s, newJob()), submit(t, s, newJob()); a.ID == b.ID {
		t.Error("jobs without a key must not be deduplicated")
	}
}

// Many workers may be told about the same jobs at once, in any order.
func TestClaimByIDOneWinner(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	const total, workers = 200, 20
	exec(t, s.pool, `INSERT INTO jobs (tenant_id, type, payload, request_hash, max_attempts, timeout_ms)
		SELECT 'acme', 'checksum', '', '', 3, 1000 FROM generate_series(1, $1)`, total)
	ids := queued(t, s)

	var mu sync.Mutex
	owner := map[string]string{}
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			me := fmt.Sprintf("w%d", i)
			mine := slices.Clone(ids)
			rand.Shuffle(len(mine), func(a, b int) { mine[a], mine[b] = mine[b], mine[a] })
			for chunk := range slices.Chunk(mine, 9) {
				jobs, err := s.Claim(context.Background(), me, longLease, chunk)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				for _, j := range jobs {
					if prev, taken := owner[j.ID]; taken {
						t.Errorf("job %s claimed by %s and %s", j.ID, prev, me)
					}
					owner[j.ID] = me
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(owner) != total {
		t.Fatalf("claimed %d of %d jobs", len(owner), total)
	}
}

func TestClaimSkipsJobsThatAreNotDue(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	later := time.Now().Add(time.Hour)
	job := submit(t, s, newJob(func(j *NewJob) { j.RunAt = &later }))
	jobs, err := s.Claim(context.Background(), "w", longLease, []string{job.ID})
	if err != nil || len(jobs) != 0 {
		t.Fatalf("claimed %d early jobs, err=%v", len(jobs), err)
	}
	makeDue(t, s, job.ID)
	if got := claimOne(t, s, "w"); got.ID != job.ID {
		t.Fatal("a due job was not claimed")
	}
}

func TestFencingRejectsWorkerAfterReclaim(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	submit(t, s, newJob())
	old := claimOne(t, s, "paused")
	expireLease(t, s, old.ID)
	if n, _, err := s.Reap(ctx, 10); err != nil || n != 1 {
		t.Fatalf("reaped %d, err=%v", n, err)
	}
	current := claimOne(t, s, "healthy")
	if current.FencingToken <= old.FencingToken {
		t.Fatalf("token went from %d to %d, want an increase", old.FencingToken, current.FencingToken)
	}

	wantErr(t, s.Heartbeat(ctx, old.ID, old.FencingToken, longLease), ErrStaleLease)
	wantErr(t, s.Complete(ctx, old.ID, old.FencingToken), ErrStaleLease)
	_, err := s.Fail(ctx, old.ID, old.FencingToken, "x", true, 0)
	wantErr(t, err, ErrStaleLease)
	wantErr(t, s.Release(ctx, old.ID, old.FencingToken), ErrStaleLease)
	if got := testutil.ToFloat64(s.metrics.stale); got != 3 {
		t.Errorf("counted %v stale results, want 3", got)
	}

	if err := s.Complete(ctx, current.ID, current.FencingToken); err != nil {
		t.Fatal(err)
	}
	if got := outcomes(t, s, old.ID); got != "lease_expired,succeeded" {
		t.Errorf("history = %s", got)
	}
}

func TestFencingRejectsExpiredLeaseBeforeReap(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	submit(t, s, newJob())
	job := claimOne(t, s, "slow")
	expireLease(t, s, job.ID)
	// Nobody has reclaimed the job, so the token is still current.
	wantErr(t, s.Complete(ctx, job.ID, job.FencingToken), ErrStaleLease)
	wantErr(t, s.Heartbeat(ctx, job.ID, job.FencingToken, longLease), ErrStaleLease)
	if got := get(t, s, job.ID).Status; got != StatusRunning {
		t.Errorf("status = %s, want running until reaped", got)
	}
}

func TestFencingAllowsOneCompletion(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	submit(t, s, newJob())
	job := claimOne(t, s, "w")
	results := make([]error, 20)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() { results[i] = s.Complete(context.Background(), job.ID, job.FencingToken) })
	}
	wg.Wait()
	ok := 0
	for _, err := range results {
		if err == nil {
			ok++
		} else {
			wantErr(t, err, ErrStaleLease)
		}
	}
	if ok != 1 {
		t.Fatalf("%d completions recorded, want 1", ok)
	}
}

func TestHeartbeatExtendsLease(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	submit(t, s, newJob())
	job := claimOne(t, s, "w")
	exec(t, s.pool, `UPDATE jobs SET lease_expires_at = now() + interval '5 seconds' WHERE id = $1`, job.ID)
	if err := s.Heartbeat(ctx, job.ID, job.FencingToken, longLease); err != nil {
		t.Fatal(err)
	}
	var left float64
	if err := s.pool.QueryRow(ctx, `SELECT extract(epoch FROM lease_expires_at - now())::float8 FROM jobs`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left < 30 {
		t.Errorf("lease has %.0fs left, want about 60", left)
	}
}

func TestFailRetriesThenDies(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	submit(t, s, newJob(attempts(2)))

	job := claimOne(t, s, "w")
	status, err := s.Fail(ctx, job.ID, job.FencingToken, "first", false, time.Hour)
	if err != nil || status != StatusQueued {
		t.Fatalf("status=%s err=%v", status, err)
	}
	if wait := time.Until(get(t, s, job.ID).RunAt); wait < 55*time.Minute {
		t.Errorf("retry is due in %s, want about an hour", wait)
	}

	makeDue(t, s, job.ID)
	job = claimOne(t, s, "w")
	status, err = s.Fail(ctx, job.ID, job.FencingToken, "bad \x00 \xff bytes", false, time.Hour)
	if err != nil || status != StatusDead {
		t.Fatalf("status=%s err=%v", status, err)
	}
	list, err := s.Attempts(ctx, job.ID)
	if err != nil || len(list) != 2 || list[0].Error != "first" || list[1].Error != "bad ? ? bytes" {
		t.Errorf("error history = %+v, err=%v", list, err)
	}
}

func TestFailPermanentGoesStraightToDead(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	submit(t, s, newJob())
	job := claimOne(t, s, "w")
	status, err := s.Fail(context.Background(), job.ID, job.FencingToken, "no", true, 0)
	if err != nil || status != StatusDead {
		t.Fatalf("status=%s err=%v", status, err)
	}
	if got := outcomes(t, s, job.ID); got != "permanent_error" {
		t.Errorf("history = %s", got)
	}
}

func TestReapCountsAttemptsUntilDead(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	id := submit(t, s, newJob(attempts(2))).ID
	for _, want := range []Status{StatusQueued, StatusDead} {
		claimOne(t, s, "crashy")
		if n, d, err := s.Reap(ctx, 10); err != nil || n+d != 0 {
			t.Fatalf("reaped a live lease: %d %d %v", n, d, err)
		}
		expireLease(t, s, id)
		if _, _, err := s.Reap(ctx, 10); err != nil {
			t.Fatal(err)
		}
		if got := get(t, s, id).Status; got != want {
			t.Fatalf("status = %s, want %s", got, want)
		}
	}
	if got := outcomes(t, s, id); got != "lease_expired,lease_expired" {
		t.Errorf("history = %s", got)
	}
}

func TestReleaseRefundsAttemptButRaisesToken(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	submit(t, s, newJob(attempts(1)))
	for want := int64(1); want <= 3; want++ { // more releases than attempts
		job := claimOne(t, s, "w")
		if job.FencingToken != want || job.AttemptCount != 1 {
			t.Fatalf("token=%d attempts=%d, want %d and 1", job.FencingToken, job.AttemptCount, want)
		}
		if err := s.Release(context.Background(), job.ID, job.FencingToken); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCancel(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()

	queued := submit(t, s, newJob())
	for range 2 { // the second call is harmless
		if job, err := s.Cancel(ctx, "acme", queued.ID); err != nil || job.Status != StatusCancelled {
			t.Fatalf("status=%s err=%v", job.Status, err)
		}
	}

	submit(t, s, newJob())
	running := claimOne(t, s, "w")
	if _, err := s.Cancel(ctx, "globex", running.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("another tenant's cancel returned %v", err)
	}
	if _, err := s.Cancel(ctx, "acme", running.ID); err != nil {
		t.Fatal(err)
	}
	wantErr(t, s.Heartbeat(ctx, running.ID, running.FencingToken, longLease), ErrStaleLease)
	wantErr(t, s.Complete(ctx, running.ID, running.FencingToken), ErrStaleLease)
	if got := outcomes(t, s, running.ID); got != "cancelled" {
		t.Errorf("history = %s", got)
	}

	submit(t, s, newJob())
	done := claimOne(t, s, "w")
	if err := s.Complete(ctx, done.ID, done.FencingToken); err != nil {
		t.Fatal(err)
	}
	_, err := s.Cancel(ctx, "acme", done.ID)
	wantErr(t, err, ErrWrongState)
}

func TestCancelRacingCompleteHasOneWinner(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	for range 100 {
		submit(t, s, newJob())
		job := claimOne(t, s, "w")
		var completeErr, cancelErr error
		var wg sync.WaitGroup
		wg.Go(func() { completeErr = s.Complete(ctx, job.ID, job.FencingToken) })
		wg.Go(func() { _, cancelErr = s.Cancel(ctx, "acme", job.ID) })
		wg.Wait()
		if (completeErr == nil) == (cancelErr == nil) {
			t.Fatalf("complete=%v cancel=%v, want exactly one winner", completeErr, cancelErr)
		}
		want := StatusSucceeded
		if cancelErr == nil {
			want = StatusCancelled
		}
		if got := get(t, s, job.ID).Status; got != want {
			t.Fatalf("status = %s, want %s", got, want)
		}
		if got := outcomes(t, s, job.ID); got != string(want) {
			t.Fatalf("history = %s, want %s", got, want)
		}
	}
}

func TestReplay(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	id := submit(t, s, newJob(attempts(1))).ID
	_, err := s.Replay(ctx, "acme", id)
	wantErr(t, err, ErrWrongState)

	first := claimOne(t, s, "w")
	if _, err := s.Fail(ctx, id, first.FencingToken, "boom", false, 0); err != nil {
		t.Fatal(err)
	}
	job, err := s.Replay(ctx, "acme", id)
	if err != nil || job.ID != id || job.Status != StatusQueued || job.AttemptCount != 0 {
		t.Fatalf("replayed job = %+v, err=%v", job, err)
	}
	second := claimOne(t, s, "w")
	if second.FencingToken != first.FencingToken+1 {
		t.Errorf("token = %d, want %d: replay must not reset it", second.FencingToken, first.FencingToken+1)
	}
	if err := s.Complete(ctx, id, second.FencingToken); err != nil {
		t.Fatal(err)
	}
	if got := outcomes(t, s, id); got != "retryable_error,succeeded" {
		t.Errorf("history = %s", got)
	}
}

func TestListPagesNewestFirst(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	var ids []string
	for range 5 {
		ids = append(ids, submit(t, s, newJob()).ID)
	}
	submit(t, s, newJob(func(j *NewJob) { j.TenantID = "globex" }))
	if _, err := s.Cancel(ctx, "acme", ids[0]); err != nil {
		t.Fatal(err)
	}

	page1, err := s.List(ctx, "acme", "", "", 3)
	if err != nil {
		t.Fatal(err)
	}
	page2, err := s.List(ctx, "acme", "", page1[2].ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	all := append(page1, page2...)
	if len(all) != 5 {
		t.Fatalf("got %d jobs, want 5", len(all))
	}
	for i, j := range all {
		if j.ID != ids[4-i] || !bytes.Equal(j.Payload, nil) {
			t.Fatalf("position %d: id=%s payload=%q", i, j.ID, j.Payload)
		}
	}
	if only, err := s.List(ctx, "acme", StatusCancelled, "", 10); err != nil || len(only) != 1 {
		t.Fatalf("status filter returned %d jobs, err=%v", len(only), err)
	}
}

// Cancel must close the attempt even when the claim that created it commits
// while Cancel is waiting for the job's row.
func TestCancelRacingClaimClosesAttempt(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	for range 400 {
		id := submit(t, s, newJob()).ID
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := s.Claim(ctx, "w", longLease, []string{id}); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if _, err := s.Cancel(ctx, "acme", id); err != nil {
				t.Error(err)
			}
		})
		wg.Wait()
		if got := outcomes(t, s, id); got != "" && got != "cancelled" {
			t.Fatalf("cancelled job has history %q", got)
		}
	}
}

// A result that waits for a lock until its lease expires must be rejected,
// even if whoever held the lock changed nothing.
func TestFencingRejectsLeaseThatExpiresWhileWaiting(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	submit(t, s, newJob())
	job := claimOne(t, s, "w")
	exec(t, s.pool, `UPDATE jobs SET lease_expires_at = now() + interval '1 second'`)

	blocker, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(ctx, `UPDATE jobs SET updated_at = now()`); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- s.Complete(ctx, job.ID, job.FencingToken) }()
	waiting := false
	for start := time.Now(); time.Since(start) < 1500*time.Millisecond; time.Sleep(20 * time.Millisecond) {
		var n int
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE NOT granted`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		waiting = waiting || n > 0
	}
	if !waiting {
		t.Fatal("Complete never waited, so this test proved nothing")
	}
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wantErr(t, <-result, ErrStaleLease)
}
