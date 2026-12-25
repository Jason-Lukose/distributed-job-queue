package publisher

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jason-Lukose/distributed-job-queue/internal/ops"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testkafka"
)

func newStore(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.New(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return store.New(pool), pool
}

func submit(t *testing.T, s *store.Store, n int) []string {
	t.Helper()
	var ids []string
	for range n {
		job, _, err := s.Submit(context.Background(), store.NewJob{
			TenantID: "acme", Type: "test", Priority: 2, MaxAttempts: 1, Timeout: time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, job.ID)
	}
	return ids
}

func outboxSize(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func start(t *testing.T, s *store.Store, sender Sender) (stop func()) {
	t.Helper()
	p := New(s, sender, 10*time.Millisecond, 50*time.Millisecond, slog.New(slog.NewTextHandler(t.Output(), nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

// recorder stands in for Kafka and can fail after storing messages.
type recorder struct {
	mu    sync.Mutex
	sent  []string
	fails int
}

func (r *recorder) Send(_ context.Context, messages []queue.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range messages {
		r.sent = append(r.sent, m.JobID)
	}
	if r.fails > 0 {
		r.fails--
		return errors.New("connection lost after sending")
	}
	return nil
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent)
}

// If the publisher dies between sending and deleting, the message is repeated.
// Here PostgreSQL drops the connection at exactly that point.
func TestCrashAfterSendResends(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	id := submit(t, s, 1)[0]
	r := &recorder{}
	_, err := s.PublishOutbox(context.Background(), 10, func(ctx context.Context, batch []store.Announcement) error {
		if err := r.Send(ctx, []queue.Message{{JobID: batch[0].JobID}}); err != nil {
			return err
		}
		testdb.Cut(t, pool)()
		return nil
	})
	if err == nil {
		t.Fatal("the crash was not noticed")
	}
	if n := outboxSize(t, pool); n != 1 {
		t.Fatalf("outbox has %d rows after the crash, want 1", n)
	}
	start(t, s, r)
	eventually(t, "resend", func() bool { return outboxSize(t, pool) == 0 })
	if got := r.all(); !slices.Equal(got, []string{id, id}) {
		t.Errorf("sent %v, want the job twice", got)
	}
}

func TestRetriesAfterSendError(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	submit(t, s, 3)
	start(t, s, &recorder{fails: 2})
	eventually(t, "outbox to drain", func() bool { return outboxSize(t, pool) == 0 })
}

func TestTwoPublishersSendEachRowOnce(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	if _, err := pool.Exec(context.Background(), `
		WITH j AS (INSERT INTO jobs (tenant_id, type, payload, request_hash, max_attempts, timeout_ms)
		           SELECT 'acme', 'test', '', '', 1, 1000 FROM generate_series(1, 3000) RETURNING id)
		INSERT INTO outbox (job_id) SELECT id FROM j`); err != nil {
		t.Fatal(err)
	}
	r := &recorder{}
	start(t, s, r)
	start(t, s, r)
	eventually(t, "outbox to drain", func() bool { return outboxSize(t, pool) == 0 })
	got := r.all()
	slices.Sort(got)
	if unique := len(slices.Compact(slices.Clone(got))); len(got) != 3000 || unique != 3000 {
		t.Errorf("sent %d messages for %d jobs, want 3000 each", len(got), unique)
	}
}

// Submissions must keep working while Kafka is down, and everything must
// arrive once it is back.
func TestKafkaDownKeepsRows(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testkafka.WithTopic(t)

	down, err := queue.NewProducer(queue.Config{Brokers: []string{"127.0.0.1:1"}, Topic: cfg.Topic})
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	stop := start(t, s, down)
	ids := submit(t, s, 20)
	stop() // returns once the attempt in progress has given up
	if n := outboxSize(t, pool); n != 20 {
		t.Fatalf("outbox has %d rows while Kafka is down, want 20", n)
	}

	up, err := queue.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer up.Close()
	start(t, s, up)
	eventually(t, "outbox to drain", func() bool { return outboxSize(t, pool) == 0 })
	c, err := queue.NewConsumer(cfg, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var got []string
	for len(got) < 20 && ctx.Err() == nil {
		got = append(got, c.Next(ctx, 100).JobIDs...)
	}
	slices.Sort(got)
	slices.Sort(ids)
	if !slices.Equal(got, ids) {
		t.Errorf("Kafka received %d jobs, want the 20 submitted", len(got))
	}
}

type stuck struct{ release chan struct{} }

func (s stuck) Send(context.Context, []queue.Message) error { <-s.release; return nil }

func TestHealth(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	run := func(sender Sender) (*Publisher, func()) {
		p := New(s, sender, 10*time.Millisecond, 10*time.Millisecond, slog.New(slog.DiscardHandler))
		p.pulse = ops.NewPulse(2 * time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { p.Run(ctx); close(done) }()
		return p, func() { cancel(); <-done }
	}

	// Restarting cannot fix a database outage, so it is not unhealthy.
	restore := testdb.Cut(t, pool)
	p, stop := run(&recorder{})
	time.Sleep(3 * time.Second)
	if err := p.Health(); err != nil {
		t.Errorf("unhealthy because PostgreSQL is down: %v", err)
	}
	stop()
	restore()

	submit(t, s, 1)
	hung := stuck{make(chan struct{})}
	p, stop = run(hung)
	defer stop()
	defer close(hung.release)
	eventually(t, "the hang to be noticed", func() bool { return p.Health() != nil })
}
