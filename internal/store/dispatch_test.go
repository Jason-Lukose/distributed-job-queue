package store

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func dispatch(t *testing.T, s *Store) int {
	t.Helper()
	n, err := s.DispatchDue(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func clearOutbox(t *testing.T, s *Store) { t.Helper(); exec(t, s.pool, `DELETE FROM outbox`) }

func TestSubmitWritesOutboxAtomically(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	keyed := newJob(func(j *NewJob) { j.IdempotencyKey = "k" })
	first := submit(t, s, keyed)
	submit(t, s, keyed) // a duplicate announces nothing
	later := time.Now().Add(time.Hour)
	submit(t, s, newJob(func(j *NewJob) { j.RunAt = &later })) // nor does a delayed job
	past := time.Now().Add(-time.Hour)
	overdue := submit(t, s, newJob(func(j *NewJob) { j.RunAt = &past }))
	if got := outbox(t, s); !slices.Equal(got, []string{first.ID, overdue.ID}) {
		t.Errorf("outbox = %v, want %v", got, []string{first.ID, overdue.ID})
	}

	// If the announcement cannot be written, the job must not be either.
	exec(t, s.pool, `ALTER TABLE outbox ADD CONSTRAINT refuse CHECK (false) NOT VALID`)
	before := len(queued(t, s))
	if _, _, err := s.Submit(ctx, newJob()); err == nil {
		t.Error("submit succeeded without its announcement")
	}
	if after := len(queued(t, s)); after != before {
		t.Error("a job was stored without its announcement")
	}
}

func TestDispatchDue(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	later := time.Now().Add(time.Hour)
	id := submit(t, s, newJob(attempts(1), func(j *NewJob) { j.RunAt = &later })).ID
	due := func(what string) {
		t.Helper()
		if n := dispatch(t, s); n != 1 || !slices.Equal(outbox(t, s), []string{id}) {
			t.Fatalf("%s: announced %d, outbox %v", what, n, outbox(t, s))
		}
		clearOutbox(t, s)
		if n := dispatch(t, s); n != 0 {
			t.Fatalf("%s: announced again at once", what)
		}
	}

	if n := dispatch(t, s); n != 0 {
		t.Fatal("announced a delayed job early")
	}
	exec(t, s.pool, `UPDATE jobs SET run_at = now(), dispatch_at = now()`)
	due("delayed job")

	job := claimOne(t, s, "w")
	if err := s.Release(ctx, id, job.FencingToken); err != nil {
		t.Fatal(err)
	}
	due("released job")

	claimOne(t, s, "w")
	expireLease(t, s, id)
	if _, dead, err := s.Reap(ctx, 10); err != nil || dead != 1 {
		t.Fatalf("dead=%d err=%v", dead, err)
	}
	if n := dispatch(t, s); n != 0 {
		t.Fatal("announced a dead job")
	}
	if _, err := s.Replay(ctx, "acme", id); err != nil {
		t.Fatal(err)
	}
	due("replayed job")
}

// Whatever puts a job back in the queue must also schedule its announcement
// and restart the count of repeats.
func TestRequeueSchedulesAnnouncement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, requeue := range map[string]func(*testing.T, *Store, Job){
		"fail": func(t *testing.T, s *Store, j Job) {
			_, err := s.Fail(ctx, j.ID, j.FencingToken, "busy", false, 300*time.Millisecond)
			wantErr(t, err, nil)
			if n := dispatch(t, s); n != 0 {
				t.Error("announced before the backoff ended")
			}
		},
		"release": func(t *testing.T, s *Store, j Job) { wantErr(t, s.Release(ctx, j.ID, j.FencingToken), nil) },
		"reap": func(t *testing.T, s *Store, j Job) {
			expireLease(t, s, j.ID)
			_, _, err := s.Reap(ctx, 10)
			wantErr(t, err, nil)
		},
		"replay": func(t *testing.T, s *Store, j Job) {
			_, err := s.Fail(ctx, j.ID, j.FencingToken, "broken", true, 0)
			wantErr(t, err, nil)
			exec(t, s.pool, `UPDATE jobs SET dispatch_at = now() + interval '1 hour', dispatch_count = 9`)
			_, err = s.Replay(ctx, "acme", j.ID)
			wantErr(t, err, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStore(t)
			submit(t, s, newJob())
			clearOutbox(t, s)
			job := claimOne(t, s, "w")
			exec(t, s.pool, `UPDATE jobs SET dispatch_at = now() + interval '1 hour', dispatch_count = 9`)
			requeue(t, s, job)
			deadline := time.Now().Add(20 * time.Second)
			for dispatch(t, s) != 1 {
				if time.Now().After(deadline) {
					t.Fatal("never announced")
				}
				time.Sleep(20 * time.Millisecond)
			}
			if n := column[int](t, s, `SELECT dispatch_count FROM jobs`)[0]; n != 1 {
				t.Errorf("dispatch_count = %d, want 1", n)
			}
		})
	}
}

func TestDispatchSkipsUnsentAnnouncements(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	submit(t, s, newJob())
	exec(t, s.pool, `UPDATE jobs SET dispatch_at = now()`)
	if n := dispatch(t, s); n != 0 {
		t.Error("announced a job whose last announcement is still in the outbox")
	}
}

// A slow publisher must not hold up another one.
func TestPublishersWorkAtTheSameTime(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	submit(t, s, newJob())
	submit(t, s, newJob())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := s.PublishOutbox(ctx, 1, func(ctx context.Context, first []Announcement) error {
		n, err := s.PublishOutbox(ctx, 1, func(_ context.Context, second []Announcement) error {
			if slices.Equal(first, second) {
				t.Error("both publishers took the same row")
			}
			return nil
		})
		if n != 1 {
			t.Errorf("the second publisher sent %d rows, want 1", n)
		}
		return err
	})
	wantErr(t, err, nil)
}

// If Kafka loses a message, PostgreSQL still knows the job is waiting.
func TestUnclaimedJobIsSentAgain(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	submit(t, s, newJob())
	clearOutbox(t, s) // the first announcement is lost
	for _, want := range []float64{60, 120, 240, 480, 960, 960} {
		wait := column[float64](t, s, `SELECT round(extract(epoch FROM dispatch_at - now()))::float8 FROM jobs`)[0]
		if wait < want-10 || wait > want {
			t.Errorf("next announcement in %.0fs, want about %.0f", wait, want)
		}
		if n := dispatch(t, s); n != 0 {
			t.Fatal("announced again too soon")
		}
		exec(t, s.pool, `UPDATE jobs SET dispatch_at = now()`)
		if n := dispatch(t, s); n != 1 {
			t.Fatal("a lost announcement was not sent again")
		}
		clearOutbox(t, s)
	}
	claimOne(t, s, "w")
	exec(t, s.pool, `UPDATE jobs SET dispatch_at = now()`)
	if n := dispatch(t, s); n != 0 {
		t.Error("announced a running job")
	}
}

func TestPublishOutboxKeepsRowsUntilSent(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	id := submit(t, s, newJob()).ID
	boom := errors.New("kafka is down")
	_, err := s.PublishOutbox(ctx, 10, func(context.Context, []Announcement) error { return boom })
	wantErr(t, err, boom)
	var got []Announcement
	n, err := s.PublishOutbox(ctx, 10, func(_ context.Context, batch []Announcement) error { got = batch; return nil })
	if err != nil || n != 1 || !slices.Equal(got, []Announcement{{JobID: id, Priority: 2}}) {
		t.Fatalf("n=%d sent=%v err=%v", n, got, err)
	}
	if left := outbox(t, s); len(left) != 0 {
		t.Errorf("outbox still holds %v", left)
	}
}

func TestDispatchersDoNotRepeatEachOther(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	const total = 500
	exec(t, s.pool, `INSERT INTO jobs (tenant_id, type, payload, request_hash, max_attempts, timeout_ms)
		SELECT 'acme', 'checksum', '', '', 3, 1000 FROM generate_series(1, $1)`, total)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				n, err := s.DispatchDue(context.Background(), 20)
				if err != nil {
					t.Error(err)
				}
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	dispatch(t, s)
	if got := outbox(t, s); len(got) != total {
		t.Errorf("%d announcements for %d jobs", len(got), total)
	}
}

// PostgreSQL may last have counted rows while the queue was empty. A backlog
// must still not make each submission and claim read all of it: that would slow
// the system down exactly when it is behind.
func TestBacklogDoesNotSlowEachJob(t *testing.T) {
	t.Parallel()
	const backlog = 5000
	s, rowsRead := countingStore(t)
	addFinished(t, s, 2000)
	exec(t, s.pool, `ANALYZE`)
	addQueued(t, s, backlog)
	ctx := context.Background()
	for name, step := range map[string]func(){
		"submit, claim, finish": func() {
			job := submit(t, s, newJob())
			got := claim(t, s, job.ID)
			if len(got) != 1 {
				t.Fatal("not claimed")
			}
			wantErr(t, s.Complete(ctx, job.ID, got[0].FencingToken), nil)
		},
		"reap":     func() { _, _, err := s.Reap(ctx, 10); wantErr(t, err, nil) },
		"wake":     func() { wakeHeld(t, s) },
		"dispatch": func() { dispatch(t, s) },
	} {
		if n := rowsRead(step); n > backlog/10 {
			t.Errorf("%s read %d rows with %d jobs waiting", name, n, backlog)
		}
	}
}

// The metrics are read every few seconds and finished jobs are never deleted,
// so their number must not matter.
func TestFinishedJobsDoNotSlowMetrics(t *testing.T) {
	t.Parallel()
	s, rowsRead := countingStore(t)
	addFinished(t, s, 20000)
	addQueued(t, s, 50)
	exec(t, s.pool, `ANALYZE`)
	n := rowsRead(func() {
		if q, err := s.QueueStats(context.Background()); err != nil || q.Waiting != 50 {
			t.Errorf("queue = %+v, err %v", q, err)
		}
	})
	if n > 1000 {
		t.Errorf("read %d rows with 50 jobs waiting", n)
	}
}

// countingStore also returns a function that says how many rows of the jobs
// table, or entries of its indexes, a step reads.
func countingStore(t *testing.T) (*Store, func(step func()) int64) {
	t.Helper()
	cfg := newStore(t).pool.Config()
	cfg.MaxConns = 1 // each connection counts the rows it read
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := New(pool).WithLimits(Limits{MaxRunning: 48})
	read := func() int64 {
		exec(t, pool, `SELECT pg_stat_force_next_flush()`)
		return column[int64](t, s, `SELECT (seq_tup_read + COALESCE(idx_tup_fetch, 0))::bigint + (SELECT COALESCE(sum(idx_tup_read), 0)::bigint
			FROM pg_stat_user_indexes WHERE relname = 'jobs') FROM pg_stat_user_tables WHERE relname = 'jobs'`)[0]
	}
	return s, func(step func()) int64 {
		before := read()
		step()
		return read() - before
	}
}

func addFinished(t *testing.T, s *Store, n int) {
	t.Helper()
	exec(t, s.pool, `INSERT INTO jobs (tenant_id, type, payload, request_hash, priority, max_attempts, run_at, timeout_ms, status, finished_at)
		SELECT 't' || i % 50, 'x', '', '', 2, 3, now(), 1000, 'succeeded', now() FROM generate_series(1, $1) i`, n)
}

func addQueued(t *testing.T, s *Store, n int) {
	t.Helper()
	exec(t, s.pool, `INSERT INTO jobs (tenant_id, type, payload, request_hash, priority, max_attempts, run_at, timeout_ms, dispatch_at)
		SELECT 't' || i % 50, 'x', '', '', 2, 3, now(), 1000, now() + interval '1 hour' FROM generate_series(1, $1) i`, n)
}
