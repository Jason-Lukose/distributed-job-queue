package scheduler

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Jason-Lukose/distributed-job-queue/internal/ops"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

const (
	tick  = 20 * time.Millisecond
	elect = 50 * time.Millisecond
)

type env struct {
	pool  *pgxpool.Pool
	store *store.Store
}

func newEnv(t *testing.T) env {
	t.Helper()
	pool := testdb.New(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return env{pool: pool, store: store.New(pool)}
}

// replica is a running scheduler whose log the test can read.
type replica struct {
	mu   sync.Mutex
	logs bytes.Buffer
	out  io.Writer
	stop func()
	s    *Scheduler
}

func (r *replica) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs.Write(p)
	return r.out.Write(p)
}

func (r *replica) logged(msg string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Count(r.logs.String(), `msg="`+msg+`"`)
}

func (e env) start(t *testing.T, cfg Config) *replica {
	t.Helper()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	r := &replica{out: t.Output()}
	log := slog.New(slog.NewTextHandler(r, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.s = New(cfg, e.pool, e.store, log)
	go func() {
		r.s.Run(ctx)
		close(done)
	}()
	r.stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Error("Run did not return after its context ended")
		}
	}
	t.Cleanup(r.stop)
	return r
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (e env) query(t *testing.T, dest any, sql string, args ...any) {
	t.Helper()
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(dest); err != nil {
		t.Fatal(err)
	}
}

func (e env) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// holders returns the backends that hold the leader lock.
func (e env) holders(t *testing.T) []int32 {
	t.Helper()
	var pids []int32
	e.query(t, &pids, `
		SELECT COALESCE(array_agg(pid), '{}') FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 1
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			AND (classid::bigint << 32 | objid::bigint) = $1`, LockKey)
	return pids
}

// waitLeader waits for a lock holder other than old.
func (e env) waitLeader(t *testing.T, old int32) int32 {
	t.Helper()
	var pid int32
	eventually(t, "a new leader", func() bool {
		pids := e.holders(t)
		if len(pids) != 1 || pids[0] == old {
			return false
		}
		pid = pids[0]
		return true
	})
	return pid
}

func (e env) submit(t *testing.T, runAt *time.Time) string {
	t.Helper()
	job, _, err := e.store.Submit(context.Background(), store.NewJob{
		TenantID: "acme", Type: "test", Priority: 2, MaxAttempts: 3, Timeout: time.Minute, RunAt: runAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	return job.ID
}

// submitDue stores a job that is due but has no outbox row, so only a
// scheduler can announce it.
func (e env) submitDue(t *testing.T) string {
	t.Helper()
	later := time.Now().Add(time.Hour)
	id := e.submit(t, &later)
	e.exec(t, `UPDATE jobs SET run_at = now(), dispatch_at = now() WHERE id = $1`, id)
	return id
}

func (e env) announced(t *testing.T, id string) bool {
	t.Helper()
	var found bool
	e.query(t, &found, `SELECT EXISTS (SELECT 1 FROM outbox WHERE job_id = $1)`, id)
	return found
}

func (e env) waitAnnounced(t *testing.T, id string) {
	t.Helper()
	eventually(t, "job to be announced", func() bool { return e.announced(t, id) })
}

func TestOneLeader(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	cfg := Config{Tick: tick, Elect: elect}
	replicas := []*replica{e.start(t, cfg), e.start(t, cfg), e.start(t, cfg)}
	leader := e.waitLeader(t, 0)
	// The lock alone does not prove that the losers stayed out, so count who
	// believes they lead too.
	eventually(t, "followers to lose several elections", func() bool {
		if pids := e.holders(t); len(pids) != 1 || pids[0] != leader {
			t.Fatalf("lock holders = %v, want only %d", pids, leader)
		}
		leaders, followers := 0, 0
		for _, r := range replicas {
			leaders += r.logged("became leader")
			if r.logged("another scheduler leads") >= 5 {
				followers++
			}
		}
		if leaders > 1 {
			t.Fatalf("%d schedulers led, want 1", leaders)
		}
		return followers == 2
	})
}

func TestFollowerTakesOver(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	cfg := Config{Tick: tick, Elect: elect}
	e.start(t, cfg)
	old := e.waitLeader(t, 0)
	e.start(t, cfg)
	e.exec(t, `SELECT pg_terminate_backend($1)`, old)
	e.waitLeader(t, old)
	e.waitAnnounced(t, e.submitDue(t))
}

// A leader that lost its lock must notice and stop working. The test takes the
// lock itself, so that no scheduler has any right to work.
func TestDeposedLeaderStops(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	r := e.start(t, Config{Tick: tick, Elect: elect})
	old := e.waitLeader(t, 0)

	ctx := context.Background()
	rival, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rival.Release()
	locked := make(chan error, 1)
	go func() {
		// Queues behind the leader, so it gets the lock the moment that ends.
		_, err := rival.Exec(ctx, `SELECT pg_advisory_lock($1)`, LockKey)
		locked <- err
	}()
	eventually(t, "the rival to wait for the lock", func() bool {
		var waiting bool
		e.query(t, &waiting, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`)
		return waiting
	})
	e.exec(t, `SELECT pg_terminate_backend($1)`, old)
	if err := <-locked; err != nil {
		t.Fatal(err)
	}
	eventually(t, "the leader to notice", func() bool { return r.logged("lost leadership") == 1 })

	id := e.submitDue(t)
	lost := r.logged("another scheduler leads")
	eventually(t, "several lost elections", func() bool { return r.logged("another scheduler leads") >= lost+5 })
	if e.announced(t, id) {
		t.Error("a scheduler without the lock announced a job")
	}

	if _, err := rival.Exec(ctx, `SELECT pg_advisory_unlock($1)`, LockKey); err != nil {
		t.Fatal(err)
	}
	e.waitAnnounced(t, id)
}

// The lock's connection can outlive the ability to work, for example when the
// password changes: old connections stay open and new ones are refused.
func TestLeaderThatCannotWorkIsReplaced(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	broken, err := pgxpool.NewWithConfig(context.Background(), e.pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	broken.Close() // every use of the pool now fails, but the lock's connection works
	r := env{pool: broken, store: store.New(broken)}.start(t, Config{Tick: tick, Elect: elect})
	eventually(t, "the broken scheduler to lead", func() bool { return r.logged("became leader") > 0 })
	e.start(t, Config{Tick: tick, Elect: elect})
	e.waitAnnounced(t, e.submitDue(t))
}

func TestDefaultSilenceLimitIsSet(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	conn, err := New(Config{Tick: time.Second, Elect: elect}, e.pool, e.store, slog.New(slog.DiscardHandler)).elect(context.Background())
	if err != nil || conn == nil {
		t.Fatalf("conn=%v err=%v", conn, err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var got string
	if err := conn.QueryRow(context.Background(), `SHOW idle_session_timeout`).Scan(&got); err != nil || got != "16s" {
		t.Errorf("idle_session_timeout = %q, want 16s (err %v)", got, err)
	}
}

// A frozen or unreachable leader keeps its connection open but says nothing.
func TestSilentLeaderIsReplaced(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	frozen := New(Config{Tick: tick, Elect: elect}, e.pool, e.store, slog.New(slog.DiscardHandler))
	frozen.silence = time.Second
	conn, err := frozen.elect(context.Background())
	if err != nil || conn == nil {
		t.Fatalf("conn=%v err=%v", conn, err)
	}
	defer frozen.disconnect(context.Background(), conn)
	old := e.holders(t)
	if len(old) != 1 {
		t.Fatalf("lock holders: %v", old)
	}
	e.start(t, Config{Tick: tick, Elect: elect})
	e.waitLeader(t, old[0])
	e.waitAnnounced(t, e.submitDue(t))
}

func TestCleanStopHandsOver(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	cfg := Config{Tick: tick, Elect: elect}
	leader := e.start(t, cfg)
	old := e.waitLeader(t, 0)
	follower := e.start(t, cfg)
	eventually(t, "the follower to lose an election", func() bool { return follower.logged("another scheduler leads") > 0 })
	leader.stop()
	e.waitLeader(t, old)
	e.waitAnnounced(t, e.submitDue(t))
}

func TestRequeuesExpiredLeaseAndAnnouncesIt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	id := e.submit(t, nil)
	jobs, err := e.store.Claim(context.Background(), "crashed", time.Hour, []string{id})
	if err != nil || len(jobs) != 1 {
		t.Fatalf("claim: %d jobs, %v", len(jobs), err)
	}
	e.exec(t, `DELETE FROM outbox`) // the row from submission
	e.exec(t, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)

	e.start(t, Config{Tick: tick, Elect: elect})
	e.waitAnnounced(t, id)
	job, err := e.store.Get(context.Background(), "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != store.StatusQueued {
		t.Errorf("status = %s, want queued", job.Status)
	}
}

func TestAnnouncesDelayedJobWhenDue(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.start(t, Config{Tick: tick, Elect: elect})
	e.waitLeader(t, 0)
	var due time.Time // by the database's clock, which the scheduler uses
	e.query(t, &due, `SELECT now() + interval '2 seconds'`)
	id := e.submit(t, &due)
	if e.announced(t, id) {
		t.Fatal("announced at submission")
	}
	e.waitAnnounced(t, id)
	var onTime bool
	e.query(t, &onTime, `SELECT created_at >= $2 FROM outbox WHERE job_id = $1`, id, due)
	if !onTime {
		t.Error("announced before it was due")
	}
}

// With a tick this long only the first one runs, so it must clear every batch.
// The limit is raised, or a job is held just as the tenant's last one ends:
// then nothing but the scheduler will start it.
func TestMissedHeldJobIsFound(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	id := e.submit(t, nil)
	e.exec(t, `DELETE FROM outbox`)
	e.exec(t, `UPDATE jobs SET hold_rank = now(), dispatch_at = now() + interval '1 hour' WHERE id = $1`, id)
	e.start(t, Config{Tick: tick, Elect: elect})
	e.waitAnnounced(t, id)
}

func TestDrainsBacklogInOneTick(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const jobs = 2*batch + 1
	e.exec(t, `INSERT INTO jobs (tenant_id, type, payload, request_hash, max_attempts, timeout_ms)
		SELECT 'acme', 'test', '', '', 1, 1000 FROM generate_series(1, $1::int)`, jobs)
	e.start(t, Config{Tick: time.Hour, Elect: elect})
	eventually(t, "the backlog to be announced", func() bool {
		var n int
		e.query(t, &n, `SELECT count(*) FROM outbox`)
		return n == jobs
	})
}

func TestRecoversFromOutage(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	r := e.start(t, Config{Tick: tick, Elect: elect})
	e.waitLeader(t, 0)

	began := time.Now()
	restore := testdb.Cut(t, e.pool)
	eventually(t, "several failed elections", func() bool { return r.logged("cannot run for leader") >= 5 })
	if got, limit := r.logged("cannot run for leader"), int(time.Since(began)/elect)+1; got > limit {
		t.Errorf("%d elections during the outage, want at most %d: it is not waiting between them", got, limit)
	}
	restore()

	// The test looks through a new pool, so that it does nothing to repair the
	// scheduler's own, which still holds connections the outage broke.
	fresh, err := pgxpool.NewWithConfig(context.Background(), e.pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fresh.Close)
	after := env{pool: fresh, store: store.New(fresh)}
	after.waitLeader(t, 0)
	after.waitAnnounced(t, after.submitDue(t))
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()
	for _, cfg := range []Config{{}, {Tick: time.Second}, {Elect: time.Second}, {Tick: -1, Elect: time.Second}} {
		if cfg.Validate() == nil {
			t.Errorf("%+v was accepted", cfg)
		}
	}
}

// Two sources for one number would make every sum on the dashboard wrong.
func TestOnlyLeaderReportsQueue(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	later := time.Now().Add(time.Hour)
	e.submit(t, &later)
	e.submitDue(t)
	e.exec(t, `UPDATE jobs SET run_at = now() - interval '90 seconds' WHERE run_at <= now()`)
	cfg := Config{Tick: tick, Elect: elect}
	a := e.start(t, cfg)
	eventually(t, "the leader to report", func() bool { return testutil.CollectAndCount(a.s) == 6 })
	q := a.s.queue.Load()
	if q.Waiting != 1 || q.Delayed != 1 || q.Running != 0 || q.OldestWaiting < 90*time.Second || q.OldestWaiting > 3*time.Minute {
		t.Errorf("queue = %+v", *q)
	}
	// Numbers from a leader that can no longer measure must not look current.
	old := New(cfg, e.pool, e.store, slog.New(slog.DiscardHandler))
	old.queue.Store(&measurement{q.QueueStats, time.Now().Add(-maxAge + 5*time.Second)})
	if n := testutil.CollectAndCount(old); n != 6 {
		t.Errorf("a slow measurement hid the last one: %d numbers, want 6", n)
	}
	old.queue.Store(&measurement{q.QueueStats, time.Now().Add(-maxAge - time.Second)})
	if n := testutil.CollectAndCount(old); n != 0 {
		t.Errorf("%d numbers from an old measurement, want none", n)
	}
	b := e.start(t, cfg)
	eventually(t, "the follower to lose an election", func() bool { return b.logged("another scheduler leads") > 0 })
	if n := testutil.CollectAndCount(b.s); n != 0 {
		t.Errorf("a follower reports %d numbers", n)
	}
	a.stop()
	eventually(t, "the new leader to report", func() bool { return testutil.CollectAndCount(b.s) == 6 })
	if n := testutil.CollectAndCount(a.s); n != 0 {
		t.Errorf("the old leader still reports %d numbers", n)
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	restore := testdb.Cut(t, e.pool)
	defer restore()
	s := New(Config{Tick: tick, Elect: elect}, e.pool, e.store, slog.New(slog.DiscardHandler))
	s.pulse = ops.NewPulse(callTimeout + 2*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	time.Sleep(callTimeout + 3*time.Second)
	if err := s.Health(); err != nil {
		t.Errorf("unhealthy because PostgreSQL is down: %v", err)
	}
	cancel()
	<-done
	// A loop that no longer goes round, for whatever reason, is unhealthy.
	eventually(t, "the stopped loop to be noticed", func() bool { return s.Health() != nil })
}
