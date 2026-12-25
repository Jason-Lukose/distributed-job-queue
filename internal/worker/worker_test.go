package worker

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jason-Lukose/distributed-job-queue/internal/handlers"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

func testConfig() Config {
	return Config{
		ID: "test", Concurrency: 3, Lease: 10 * time.Second, Heartbeat: 100 * time.Millisecond,
		RetryWait:     20 * time.Millisecond,
		ShutdownGrace: 10 * time.Second, StopGrace: 100 * time.Millisecond,
		BackoffBase: time.Millisecond, BackoffMax: 10 * time.Millisecond,
	}
}

func newStore(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.New(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return store.New(pool), pool
}

// pollSource announces whatever is due by asking PostgreSQL, standing in for the
// outbox, scheduler, and Kafka in tests of how a worker runs jobs.
type pollSource struct{ pool *pgxpool.Pool }

func (p pollSource) Next(ctx context.Context, limit int) queue.Batch {
	rows, err := p.pool.Query(ctx, `SELECT id::text FROM jobs
		WHERE status = 'queued' AND run_at <= now() ORDER BY run_at, id LIMIT $1`, limit)
	var ids []string
	if err == nil {
		ids, _ = pgx.CollectRows(rows, pgx.RowTo[string])
	}
	if len(ids) == 0 {
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
	return queue.Batch{JobIDs: ids, Done: func(context.Context) error { return nil }}
}

func (pollSource) Close() {}

// start runs a worker whose only handler is h. The returned function begins a
// clean shutdown and waits for it.
func start(t *testing.T, src Source, s *store.Store, cfg Config, h handlers.Func) (stop func()) {
	t.Helper()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := New(cfg, src, s, map[string]handlers.Func{"test": h}, slog.New(slog.NewTextHandler(t.Output(), nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func submit(t *testing.T, s *store.Store, maxAttempts int32, timeout time.Duration) string {
	t.Helper()
	job, _, err := s.Submit(context.Background(), store.NewJob{
		TenantID: "acme", Type: "test", Priority: 2, MaxAttempts: maxAttempts, Timeout: timeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	return job.ID
}

func get(t *testing.T, s *store.Store, id string) store.Job {
	t.Helper()
	job, err := s.Get(context.Background(), "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func waitStatus(t *testing.T, s *store.Store, id string, want store.Status) store.Job {
	t.Helper()
	var job store.Job
	eventually(t, "status "+string(want), func() bool { job = get(t, s, id); return job.Status == want })
	return job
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

func TestConcurrencyLimit(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	var ids []string
	for range 20 {
		ids = append(ids, submit(t, s, 1, time.Minute))
	}
	var running atomic.Int64
	var mu sync.Mutex
	var peak int64
	start(t, pollSource{pool}, s, testConfig(), func(context.Context, store.Job) error {
		n := running.Add(1)
		defer running.Add(-1)
		mu.Lock()
		peak = max(peak, n)
		mu.Unlock()
		time.Sleep(30 * time.Millisecond)
		return nil
	})
	for _, id := range ids {
		waitStatus(t, s, id, store.StatusSucceeded)
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != 3 {
		t.Errorf("at most %d jobs ran at once, want exactly 3", peak)
	}
}

func TestHeartbeatKeepsLongJob(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testConfig()
	cfg.Lease = 2 * time.Second
	id := submit(t, s, 1, time.Minute)
	start(t, pollSource{pool}, s, cfg, func(context.Context, store.Job) error {
		time.Sleep(4 * time.Second) // twice the lease
		return nil
	})
	if job := waitStatus(t, s, id, store.StatusSucceeded); job.FencingToken != 1 {
		t.Errorf("job was claimed %d times, want once", job.FencingToken)
	}
}

func TestCancelStopsHandler(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	id := submit(t, s, 5, time.Minute)
	stopped := make(chan error, 1)
	start(t, pollSource{pool}, s, testConfig(), func(ctx context.Context, _ store.Job) error {
		<-ctx.Done()
		stopped <- context.Cause(ctx)
		return ctx.Err()
	})
	waitStatus(t, s, id, store.StatusRunning)
	if _, err := s.Cancel(context.Background(), "acme", id); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-stopped:
		if !errors.Is(cause, errLost) {
			t.Errorf("handler stopped because %v", cause)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("handler was not told to stop")
	}
	if got := get(t, s, id).Status; got != store.StatusCancelled {
		t.Errorf("status = %s", got)
	}
}

func TestFailuresAreClassified(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		handler  handlers.Func
		attempts int64
		lastErr  string
	}{
		"temporary": {func(context.Context, store.Job) error { return errors.New("busy") }, 2, "busy"},
		"permanent": {func(context.Context, store.Job) error { return handlers.Permanent(errors.New("bad")) }, 1, "bad"},
		"panic":     {func(context.Context, store.Job) error { panic("oops") }, 2, "handler panicked: oops"},
		"timeout":   {func(ctx context.Context, _ store.Job) error { <-ctx.Done(); return ctx.Err() }, 2, "timed out after 150ms"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, pool := newStore(t)
			id := submit(t, s, 2, 150*time.Millisecond)
			start(t, pollSource{pool}, s, testConfig(), tc.handler)
			job := waitStatus(t, s, id, store.StatusDead)
			if job.FencingToken != tc.attempts || job.LastError != tc.lastErr {
				t.Errorf("attempts=%d error=%q, want %d and %q", job.FencingToken, job.LastError, tc.attempts, tc.lastErr)
			}
		})
	}
}

func TestHandlerIgnoringTimeoutDoesNotHoldJob(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	id := submit(t, s, 1, 100*time.Millisecond)
	unblock := make(chan struct{})
	start(t, pollSource{pool}, s, testConfig(), func(context.Context, store.Job) error { <-unblock; return nil })
	t.Cleanup(func() { close(unblock) }) // runs before the worker is stopped
	job := waitStatus(t, s, id, store.StatusDead)
	if job.LastError != "timed out after 100ms" {
		t.Errorf("error = %q", job.LastError)
	}
}

func TestShutdownFinishesRunningJobAndClaimsNoMore(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testConfig()
	cfg.Concurrency = 1
	first, second := submit(t, s, 1, time.Minute), submit(t, s, 1, time.Minute)
	stop := start(t, pollSource{pool}, s, cfg, func(context.Context, store.Job) error { time.Sleep(500 * time.Millisecond); return nil })
	waitStatus(t, s, first, store.StatusRunning)
	stop()
	if got := get(t, s, first).Status; got != store.StatusSucceeded {
		t.Errorf("running job is %s, want succeeded", got)
	}
	if got := get(t, s, second); got.Status != store.StatusQueued || got.FencingToken != 0 {
		t.Errorf("waiting job is %s with token %d, want untouched", got.Status, got.FencingToken)
	}
}

func TestShutdownReleasesUnfinishedJob(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testConfig()
	cfg.ShutdownGrace = 100 * time.Millisecond
	id := submit(t, s, 1, time.Minute)
	stop := start(t, pollSource{pool}, s, cfg, func(ctx context.Context, _ store.Job) error { <-ctx.Done(); return ctx.Err() })
	waitStatus(t, s, id, store.StatusRunning)
	stop()
	job := get(t, s, id)
	if job.Status != store.StatusQueued || job.AttemptCount != 0 {
		t.Errorf("status=%s attempts=%d, want queued with the attempt refunded", job.Status, job.AttemptCount)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	t.Parallel()
	w := &Worker{cfg: Config{BackoffBase: time.Second, BackoffMax: 5 * time.Second}}
	for attempt, limit := range map[int32]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 4: 5 * time.Second, 1000: 5 * time.Second} {
		var longest time.Duration
		for range 2000 {
			longest = max(longest, w.backoff(attempt))
		}
		if longest > limit+time.Millisecond || longest < limit*9/10 {
			t.Errorf("attempt %d: longest wait %s, want close to %s", attempt, longest, limit)
		}
	}
}

func TestStuckHandlerKeepsItsSlot(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testConfig()
	cfg.Concurrency = 1
	stuck := submit(t, s, 1, 100*time.Millisecond)
	waiting := submit(t, s, 1, time.Minute)
	unblock := make(chan struct{})
	start(t, pollSource{pool}, s, cfg, func(_ context.Context, job store.Job) error {
		if job.ID == stuck {
			<-unblock
		}
		return nil
	})
	release := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(release)
	waitStatus(t, s, stuck, store.StatusDead)
	time.Sleep(300 * time.Millisecond) // many polls, in which nothing may start
	if got := get(t, s, waiting).Status; got != store.StatusQueued {
		t.Errorf("second job is %s while the only slot is stuck", got)
	}
	release()
	waitStatus(t, s, waiting, store.StatusSucceeded)
}

func TestOutageLongerThanLeaseStopsHandler(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testConfig()
	cfg.Lease = 2 * time.Second
	id := submit(t, s, 1, time.Minute)
	stopped := make(chan error, 1)
	start(t, pollSource{pool}, s, cfg, func(ctx context.Context, _ store.Job) error {
		<-ctx.Done()
		stopped <- context.Cause(ctx)
		return ctx.Err()
	})
	waitStatus(t, s, id, store.StatusRunning)
	restore := testdb.Cut(t, pool)
	defer restore()
	select {
	case cause := <-stopped:
		if !errors.Is(cause, errLost) {
			t.Errorf("handler stopped because %v", cause)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("handler kept running after its lease must have expired")
	}
}

func TestResultIsRecordedAfterShortOutage(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testConfig()
	id := submit(t, s, 1, time.Minute)
	finish := make(chan struct{})
	start(t, pollSource{pool}, s, cfg, func(context.Context, store.Job) error { <-finish; return nil })
	waitStatus(t, s, id, store.StatusRunning)
	restore := testdb.Cut(t, pool)
	close(finish)
	time.Sleep(500 * time.Millisecond)
	restore()
	if job := waitStatus(t, s, id, store.StatusSucceeded); job.FencingToken != 1 {
		t.Errorf("job was claimed %d times, want once", job.FencingToken)
	}
}

// slowReplies returns a store whose answers from PostgreSQL arrive late.
func slowReplies(t *testing.T, pool *pgxpool.Pool, delay time.Duration) *store.Store {
	t.Helper()
	cfg := pool.Config()
	target := net.JoinHostPort(cfg.ConnConfig.Host, strconv.Itoa(int(cfg.ConnConfig.Port)))
	cfg.ConnConfig.DialFunc = func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", target)
		return slowConn{conn, delay}, err
	}
	slow, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(slow.Close)
	return store.New(slow)
}

type slowConn struct {
	net.Conn
	delay time.Duration
}

func (c slowConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	time.Sleep(c.delay)
	return n, err
}

// A claim that PostgreSQL has committed must not be dropped because the reply
// took longer than a heartbeat: the job would sit leased with nobody running it.
func TestSlowClaimReplyIsNotDropped(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	id := submit(t, s, 1, time.Minute)
	cfg := testConfig()
	start(t, pollSource{pool}, slowReplies(t, pool, 2*cfg.Heartbeat), cfg, func(context.Context, store.Job) error { return nil })
	if job := waitStatus(t, s, id, store.StatusSucceeded); job.FencingToken != 1 {
		t.Errorf("job was claimed %d times, want once", job.FencingToken)
	}
}
