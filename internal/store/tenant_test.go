package store

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func tenant(id string) func(*NewJob)       { return func(j *NewJob) { j.TenantID = id } }
func priority(p int16) func(*NewJob)       { return func(j *NewJob) { j.Priority = p } }
func limited(t *testing.T, n int32) *Store { return newStore(t).WithLimits(Limits{MaxRunning: n}) }

func claim(t *testing.T, s *Store, ids ...string) []Job {
	t.Helper()
	jobs, err := s.Claim(context.Background(), "w", longLease, ids)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func held(t *testing.T, s *Store) []string {
	t.Helper()
	return column[string](t, s, `SELECT id::text FROM jobs WHERE `+isHeld+` ORDER BY id`)
}

// due moves a job's due time into the past.
func due(t *testing.T, s *Store, id string, ago time.Duration) {
	t.Helper()
	exec(t, s.pool, `UPDATE jobs SET run_at = now() - $2::interval WHERE id = $1`, id, ago)
}

func wakeHeld(t *testing.T, s *Store) int {
	t.Helper()
	n, err := s.WakeHeld(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// Many workers claim one tenant's jobs at once. The limit must hold at every
// moment, and every job must still run.
func TestRunningLimitHoldsUnderConcurrency(t *testing.T) {
	t.Parallel()
	const limit, total = 5, 120
	s := limited(t, limit)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range total {
		submit(t, s, newJob(priority(int16(i%3+1))))
	}
	var running, done atomic.Int64
	var mu sync.Mutex
	var most int64
	// Closed once the limit is reached. Until then no job ends, so that a slow
	// machine reaches it too.
	full := make(chan struct{})
	reached := sync.OnceFunc(func() { close(full) })
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for done.Load() < total && ctx.Err() == nil {
				var ids []string
				_, err := s.PublishOutbox(ctx, 4, func(_ context.Context, batch []Announcement) error {
					for _, a := range batch {
						ids = append(ids, a.JobID)
					}
					return nil
				})
				if err != nil {
					t.Error(err)
					return
				}
				if len(ids) == 0 {
					// As the scheduler does: a job can be held just as the last one ends.
					if _, err := s.WakeHeld(ctx, 10); err != nil {
						t.Error(err)
						return
					}
					continue
				}
				jobs, err := s.Claim(ctx, "w", longLease, ids)
				if err != nil {
					t.Error(err)
					return
				}
				now := running.Add(int64(len(jobs)))
				mu.Lock()
				most = max(most, now)
				mu.Unlock()
				if now >= limit {
					reached()
				}
				select {
				case <-full:
				case <-ctx.Done():
					return
				}
				time.Sleep(20 * time.Millisecond) // lets others try to pass the limit
				for _, j := range jobs {
					running.Add(-1) // first, so that the count is never too high
					if err := s.Complete(ctx, j.ID, j.FencingToken); err != nil {
						t.Error(err)
					}
					done.Add(1)
				}
			}
		})
	}
	wg.Wait()
	if most != limit || done.Load() != total {
		t.Errorf("at most %d ran at once and %d finished, want %d and %d", most, done.Load(), limit, total)
	}
}

func TestHeldJobKeepsAttemptAndDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	s := limited(t, 1)
	first, second := submit(t, s, newJob()).ID, submit(t, s, newJob()).ID
	other := submit(t, s, newJob(tenant("other"))).ID
	// One message batch holds jobs of both tenants.
	got := claim(t, s, first, second, other)
	if len(got) != 2 || get(t, s, first).Status != StatusRunning {
		t.Fatalf("claimed %d jobs, want the first of each tenant", len(got))
	}
	j := get(t, s, second)
	if j.Status != StatusQueued || j.AttemptCount != 0 || j.FencingToken != 0 || outcomes(t, s, second) != "" {
		t.Errorf("held job: %+v", j)
	}
	if h := held(t, s); !slices.Equal(h, []string{second}) {
		t.Errorf("held %v", h)
	}
	q, err := s.QueueStats(context.Background())
	if err != nil || q.Held != 1 || q.Waiting != 0 || q.Running != 2 || q.OldestWaiting != 0 {
		t.Errorf("queue = %+v, err %v", q, err)
	}
}

// Whatever ends a running job, the next held one must be announced once.
func TestEveryEndingFreesAPlace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, c := range map[string]struct {
		end func(*Store, Job) error
		// atOnce is false if the scheduler has to find the free place.
		atOnce bool
	}{
		"success": {func(s *Store, j Job) error { return s.Complete(ctx, j.ID, j.FencingToken) }, true},
		"dead": {func(s *Store, j Job) error {
			_, err := s.Fail(ctx, j.ID, j.FencingToken, "x", true, 0)
			return err
		}, true},
		"retry": {func(s *Store, j Job) error {
			_, err := s.Fail(ctx, j.ID, j.FencingToken, "x", false, time.Hour)
			return err
		}, true},
		"release": {func(s *Store, j Job) error { return s.Release(ctx, j.ID, j.FencingToken) }, true},
		"cancel":  {func(s *Store, j Job) error { _, err := s.Cancel(ctx, "acme", j.ID); return err }, false},
		"lease lost": {func(s *Store, j Job) error {
			_, err := s.pool.Exec(ctx, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, j.ID)
			_, _, reapErr := s.Reap(ctx, 10)
			return errors.Join(err, reapErr)
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := limited(t, 1)
			running := submit(t, s, newJob()).ID
			next, last := submit(t, s, newJob()).ID, submit(t, s, newJob()).ID
			jobs := claim(t, s, running)
			claim(t, s, next, last)
			clearOutbox(t, s)
			if n := wakeHeld(t, s); n != 0 {
				t.Fatalf("woke %d jobs while the tenant was at its limit", n)
			}
			wantErr(t, c.end(s, jobs[0]), nil)
			if got := outbox(t, s); c.atOnce != slices.Equal(got, []string{next}) {
				t.Errorf("announced %v at once, want the next job: %v", got, c.atOnce)
			}
			wakeHeld(t, s)
			wakeHeld(t, s) // the place is spoken for
			if got := outbox(t, s); !slices.Equal(got, []string{next}) {
				t.Errorf("announced %v, want only %s", got, next)
			}
			if got := claim(t, s, next); len(got) != 1 {
				t.Error("the woken job did not start")
			}
		})
	}
}

// A steady stream of newer, more urgent jobs must not keep an old one out.
func TestHeldLowJobIsNotStarved(t *testing.T) {
	t.Parallel()
	s := limited(t, 1)
	ctx := context.Background()
	running := claim(t, s, submit(t, s, newJob()).ID)[0]
	low := submit(t, s, newJob(priority(1))).ID
	due(t, s, low, 4*time.Minute)
	high := submit(t, s, newJob(priority(3))).ID
	claim(t, s, low, high)

	// Four minutes are not enough to pass a new high job, but six are.
	wantErr(t, s.Complete(ctx, running.ID, running.FencingToken), nil)
	got := claim(t, s, high)
	if len(got) != 1 || len(held(t, s)) != 1 {
		t.Fatal("the high job did not go first")
	}
	claim(t, s, low)
	due(t, s, low, 6*time.Minute)
	claim(t, s, low) // held again, by its new due time
	clearOutbox(t, s)
	wantErr(t, s.Complete(ctx, high, got[0].FencingToken), nil)
	if o := outbox(t, s); !slices.Equal(o, []string{low}) {
		t.Fatalf("announced %v, want the low job", o)
	}
	// It is on its way. A newer job may take the place first, but only once.
	thief := claim(t, s, submit(t, s, newJob(priority(3))).ID)
	if len(claim(t, s, low)) != 0 || len(thief) != 1 {
		t.Fatal("the limit did not hold")
	}
	wantErr(t, s.Complete(ctx, thief[0].ID, thief[0].FencingToken), nil)
	exec(t, s.pool, `UPDATE jobs SET hold_rank = `+holdRank+` WHERE id = $1`, low) // as if not woken yet
	if len(claim(t, s, submit(t, s, newJob(priority(3))).ID)) != 0 {
		t.Error("a newer job took the place of one that had waited longer")
	}
	if len(claim(t, s, low)) != 1 {
		t.Error("the low job did not start")
	}
}

// Jobs that would only be refused must not travel through Kafka, where other
// tenants' messages would wait behind them.
func TestSubmitJoinsHeldJobs(t *testing.T) {
	t.Parallel()
	s := limited(t, 1)
	ctx := context.Background()
	a, b := submit(t, s, newJob()).ID, submit(t, s, newJob()).ID
	running := claim(t, s, a, b)[0]
	clearOutbox(t, s)
	urgent := submit(t, s, newJob(priority(3))).ID
	later := time.Now().Add(time.Hour)
	delayed := submit(t, s, newJob(func(j *NewJob) { j.RunAt = &later })).ID
	if h := held(t, s); !slices.Contains(h, urgent) || slices.Contains(h, delayed) || len(outbox(t, s)) != 0 {
		t.Errorf("held %v and announced %v, want the urgent job held and the delayed one untouched", h, outbox(t, s))
	}
	other := submit(t, s, newJob(tenant("other"))).ID
	wantErr(t, s.Complete(ctx, running.ID, running.FencingToken), nil)
	if o := outbox(t, s); !slices.Equal(o, []string{other, urgent}) {
		t.Errorf("announced %v, want the other tenant's job and then the urgent one", o)
	}
}

func TestWakeHeldFillsRaisedLimits(t *testing.T) {
	t.Parallel()
	s := limited(t, 1)
	for _, name := range []string{"a", "b", "c"} {
		var ids []string
		for range 6 {
			ids = append(ids, submit(t, s, newJob(tenant(name))).ID)
		}
		claim(t, s, ids...)
	}
	clearOutbox(t, s)
	exec(t, s.pool, `UPDATE tenants SET max_running = CASE tenant_id WHEN 'a' THEN 4 ELSE 3 END WHERE tenant_id <> 'b'`)
	if n := wakeHeld(t, s); n != 5 {
		t.Errorf("woke %d jobs, want 3 for a and 2 for c", n)
	}
	if n := wakeHeld(t, s); n != 0 {
		t.Errorf("woke %d more jobs than there are places", n)
	}
	if got := claim(t, s, outbox(t, s)...); len(got) != 5 {
		t.Errorf("%d of 5 woken jobs started", len(got))
	}
}

// Messages for held jobs would only delay other tenants. But the jobs must have
// a time, or going back to an older version would strand them.
func TestHeldJobsAreNotAnnouncedAgain(t *testing.T) {
	t.Parallel()
	s := limited(t, 1)
	a, b := submit(t, s, newJob()).ID, submit(t, s, newJob()).ID
	claim(t, s, a, b)
	clearOutbox(t, s)
	exec(t, s.pool, `UPDATE jobs SET dispatch_at = now() WHERE status = 'queued'`)
	dispatch(t, s)
	if o := outbox(t, s); len(o) != 0 {
		t.Errorf("announced %v while the tenant was at its limit", o)
	}
	if n := column[float64](t, s, `SELECT extract(epoch FROM dispatch_at - now())::float8 FROM jobs WHERE id = '`+b+`'`)[0]; n < 900 || n > 960 {
		t.Errorf("next look in %v s, want 16 minutes", n)
	}
}

// Woken low jobs can be stuck behind other tenants' low jobs. The places they
// were promised must not stay empty while this tenant has a high job.
func TestStuckLowJobsDoNotBlockHigh(t *testing.T) {
	t.Parallel()
	s := limited(t, 2)
	ctx := context.Background()
	running := claim(t, s, submit(t, s, newJob()).ID, submit(t, s, newJob()).ID)
	var lows []string
	for range 4 {
		lows = append(lows, submit(t, s, newJob(priority(1))).ID)
	}
	claim(t, s, lows...)
	for _, j := range running {
		wantErr(t, s.Complete(ctx, j.ID, j.FencingToken), nil)
	}
	clearOutbox(t, s) // two low jobs are on their way
	high := submit(t, s, newJob(priority(3))).ID
	if n := wakeHeld(t, s); n != 0 {
		t.Fatalf("woke %d jobs at once; the low jobs have had no time to arrive", n)
	}
	exec(t, s.pool, `UPDATE jobs SET updated_at = updated_at - $1::interval WHERE hold_rank = '-infinity'`, promise)
	wakeHeld(t, s)
	wakeHeld(t, s)
	if o := outbox(t, s); !slices.Equal(o, []string{high}) {
		t.Fatalf("announced %v, want only the high job", o)
	}
	if len(claim(t, s, high)) != 1 {
		t.Error("the high job did not start")
	}
	if n := len(claim(t, s, lows...)); n != 1 {
		t.Errorf("%d low jobs started in the one place left", n)
	}
}

// An older worker leaves the mark of a woken job when it claims it. If that job
// then waits to be retried, it must not keep a place.
func TestWaitingRetryKeepsNoPlace(t *testing.T) {
	t.Parallel()
	s := limited(t, 1)
	a, b := submit(t, s, newJob()).ID, submit(t, s, newJob()).ID
	exec(t, s.pool, `UPDATE jobs SET hold_rank = '-infinity', run_at = now() + interval '5 minutes' WHERE id = $1`, a)
	exec(t, s.pool, `UPDATE jobs SET hold_rank = now() WHERE id = $1`, b)
	if n := wakeHeld(t, s); n != 1 {
		t.Errorf("woke %d jobs, want 1", n)
	}
}

// Counting a submission does not wait for the disk. Storing the job must (rule
// 1), also on the same connection.
func TestRateLimitLeavesCommitsDurable(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	cfg := s.pool.Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	one := New(pool)
	submit(t, one, newJob())
	if got := column[string](t, one, `SHOW synchronous_commit`)[0]; got != "on" {
		t.Errorf("synchronous_commit is %s after a submission", got)
	}
}

func TestSubmitRate(t *testing.T) {
	t.Parallel()
	s := newStore(t).WithLimits(Limits{SubmitRate: 5})
	ctx := context.Background()
	key := func(k string) func(*NewJob) { return func(j *NewJob) { j.IdempotencyKey = k } }
	// Freeze the refill, so that the test does not depend on its own speed.
	empty := func(tokens float64, ago time.Duration) {
		exec(t, s.pool, `UPDATE tenants SET tokens = $1, refilled_at = clock_timestamp() - $2::interval`, tokens, ago)
	}
	first := submit(t, s, newJob(key("k")))
	if n := column[float64](t, s, `SELECT tokens FROM tenants`); !slices.Equal(n, []float64{9}) {
		t.Errorf("tokens after the first submission: %v, want a burst of 10 less one", n)
	}
	empty(0, -time.Hour) // in the future: no refill, and no negative one
	_, _, err := s.Submit(ctx, newJob())
	wantErr(t, err, ErrTooFast)
	if n := len(queued(t, s)); n != 1 {
		t.Errorf("%d jobs stored, want 1: a refused job must leave nothing behind", n)
	}
	// Q-03 holds even over the limit.
	again, duplicate, err := s.Submit(ctx, newJob(key("k")))
	if err != nil || !duplicate || again.ID != first.ID {
		t.Errorf("repeat over the limit: %v, duplicate=%v, err=%v", again.ID, duplicate, err)
	}
	submit(t, s, newJob(tenant("other"))) // not affected

	empty(0, 500*time.Millisecond) // refills at least 2.5
	submit(t, s, newJob())
	submit(t, s, newJob())
	empty(0, time.Hour) // never more than the burst
	submit(t, s, newJob())
	if n := column[float64](t, s, `SELECT tokens FROM tenants WHERE tenant_id = 'acme'`); n[0] != 9 {
		t.Errorf("%v tokens after a long pause, want 9", n)
	}
	// A limit of the tenant's own, set before it ever submitted anything.
	exec(t, s.pool, `INSERT INTO tenants (tenant_id, submit_rate) VALUES ('big', 50)`)
	submit(t, s, newJob(tenant("big")))
	if n := column[float64](t, s, `SELECT tokens FROM tenants WHERE tenant_id = 'big'`); n[0] != 99 {
		t.Errorf("%v tokens for a tenant with a rate of 50, want 99", n)
	}
}

// Replicas share one count, so none of them may work from an old one.
func TestSubmitRateIsShared(t *testing.T) {
	t.Parallel()
	s := newStore(t).WithLimits(Limits{SubmitRate: 10})
	// Stop the refill, so that a slow machine does not earn more tokens.
	exec(t, s.pool, `CREATE FUNCTION stop_clock() RETURNS trigger LANGUAGE plpgsql AS
		$$ BEGIN NEW.refilled_at = now() + interval '1 hour'; RETURN NEW; END $$`)
	exec(t, s.pool, `CREATE TRIGGER stop_clock BEFORE INSERT OR UPDATE ON tenants FOR EACH ROW EXECUTE FUNCTION stop_clock()`)
	exec(t, s.pool, `INSERT INTO tenants (tenant_id, tokens) VALUES ('acme', 7)`)
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for range 30 {
		wg.Go(func() {
			switch _, _, err := s.Submit(context.Background(), newJob()); {
			case err == nil:
				accepted.Add(1)
			case !errors.Is(err, ErrTooFast):
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := accepted.Load(); n != 7 {
		t.Errorf("accepted %d of 30 submissions with 7 tokens", n)
	}
}
