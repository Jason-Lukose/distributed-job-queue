package worker

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testkafka"
)

func consume(t *testing.T, cfg queue.Config) *queue.Consumer {
	t.Helper()
	c, err := queue.NewConsumer(cfg, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func announce(t *testing.T, cfg queue.Config, ids ...string) {
	t.Helper()
	p, err := queue.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	messages := make([]queue.Message, len(ids))
	for i, id := range ids {
		messages[i] = queue.Message{JobID: id, Priority: queue.Normal}
	}
	if err := p.Send(context.Background(), messages); err != nil {
		t.Fatal(err)
	}
}

// lag returns a function that counts messages Kafka still considers waiting.
func lag(t *testing.T, cfg queue.Config) func() int64 {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	return func() int64 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		ends, err := admin.ListEndOffsets(ctx, cfg.Topic)
		if err != nil {
			t.Fatal(err)
		}
		done, err := admin.FetchOffsets(ctx, cfg.Group)
		if err != nil {
			t.Fatal(err)
		}
		var waiting int64
		ends.Each(func(end kadm.ListedOffset) {
			waiting += end.Offset
			if o, ok := done.Lookup(end.Topic, end.Partition); ok && o.At > 0 {
				waiting -= o.At
			}
		})
		return waiting
	}
}

// Q-11: while PostgreSQL cannot record the claim, Kafka must keep the message.
func TestOffsetCommittedOnlyAfterClaim(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testkafka.WithTopic(t)
	waiting := lag(t, cfg)
	id := submit(t, s, 1, time.Minute)
	restore := testdb.Cut(t, pool)
	announce(t, cfg, id)

	src := &countingSource{Source: consume(t, cfg)}
	start(t, src, s, testConfig(), func(context.Context, store.Job) error { return nil })
	eventually(t, "the worker to receive the message", func() bool { return src.received.Load() > 0 })
	time.Sleep(300 * time.Millisecond) // long enough for a wrong commit to land
	if n := waiting(); n != 1 {
		t.Errorf("lag is %d while the claim is impossible, want 1", n)
	}
	restore()
	waitStatus(t, s, id, store.StatusSucceeded)
	eventually(t, "the offset to be committed", func() bool { return waiting() == 0 })
}

type countingSource struct {
	Source
	received atomic.Int64
}

func (c *countingSource) Next(ctx context.Context, limit int) queue.Batch {
	b := c.Source.Next(ctx, limit)
	c.received.Add(int64(len(b.JobIDs)))
	return b
}

// F-5 in small: the same message many times, to two workers.
func TestDuplicateMessageRunsOnce(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	cfg := testkafka.WithTopic(t)
	waiting := lag(t, cfg)
	id := submit(t, s, 5, time.Minute)
	for range 40 {
		announce(t, cfg, id)
	}
	var runs atomic.Int64
	for _, name := range []string{"a", "b"} {
		wc := testConfig()
		wc.ID = name
		start(t, consume(t, cfg), s, wc, func(context.Context, store.Job) error { runs.Add(1); return nil })
	}
	eventually(t, "every message to be consumed", func() bool { return waiting() == 0 })
	job := waitStatus(t, s, id, store.StatusSucceeded)
	if runs.Load() != 1 || job.FencingToken != 1 {
		t.Errorf("ran %d times, claimed %d times, want once", runs.Load(), job.FencingToken)
	}
}

// Work a busy worker cannot start must stay visible in Kafka and reach a
// second worker, not wait inside the first.
func TestFullWorkerStopsTakingMessages(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	cfg := testkafka.WithTopic(t)
	waiting := lag(t, cfg)
	var ids []string
	for range 24 {
		ids = append(ids, submit(t, s, 1, time.Minute))
	}
	announce(t, cfg, ids...)
	unblock := make(chan struct{})
	start(t, consume(t, cfg), s, testConfig(), func(context.Context, store.Job) error { <-unblock; return nil })
	eventually(t, "three jobs to start", func() bool { return waiting() == 21 })
	time.Sleep(300 * time.Millisecond)
	if n := waiting(); n != 21 {
		t.Errorf("lag = %d with 3 of 24 jobs running, want 21", n)
	}

	var second atomic.Int64
	wc := testConfig()
	wc.ID = "second"
	start(t, consume(t, cfg), s, wc, func(context.Context, store.Job) error { second.Add(1); return nil })
	eventually(t, "the second worker to help", func() bool { return second.Load() >= 5 })
	close(unblock)
	for _, id := range ids {
		waitStatus(t, s, id, store.StatusSucceeded)
	}
}

// A claimed job that has to wait for a slot would hold a lease nobody renews.
func TestClaimsOnlyWhatFitsInFreeSlots(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	cfg := testkafka.WithTopic(t)
	waiting := lag(t, cfg)
	unblock := make(chan struct{})
	defer close(unblock)
	start(t, consume(t, cfg), s, testConfig(), func(context.Context, store.Job) error { <-unblock; return nil })
	busy := submit(t, s, 1, time.Minute)
	announce(t, cfg, busy)
	waitStatus(t, s, busy, store.StatusRunning)

	// One slot of three is taken. The rest are announced in one batch.
	var ids []string
	for range 12 {
		ids = append(ids, submit(t, s, 1, time.Minute))
	}
	announce(t, cfg, ids...)
	eventually(t, "the free slots to fill", func() bool { return waiting() <= 10 })
	time.Sleep(300 * time.Millisecond)
	var running int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE status = 'running'`).Scan(&running); err != nil {
		t.Fatal(err)
	}
	if running != 3 {
		t.Errorf("%d jobs claimed by a worker with 3 slots", running)
	}
}

// Kafka being down must not eat into the time running jobs have to finish.
func TestShutdownDoesNotWaitForKafka(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	hung := hungSource{pollSource{pool}, make(chan struct{})}
	defer close(hung.release)
	id := submit(t, s, 1, time.Minute)
	running, finish := make(chan struct{}), make(chan struct{})
	stop := start(t, hung, s, testConfig(), func(context.Context, store.Job) error { close(running); <-finish; return nil })
	<-running
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	close(finish)
	waitStatus(t, s, id, store.StatusSucceeded)
	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		t.Fatal("shutdown waited for Kafka")
	}
}

type hungSource struct {
	pollSource
	release chan struct{}
}

func (h hungSource) Close() { <-h.release }

// Workers coming and going move partitions around while messages are being
// handled. Every job must still run, and none may be recorded twice.
func TestRebalancingLosesNothing(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	cfg := testkafka.WithTopic(t)
	var ids []string
	for range 150 {
		ids = append(ids, submit(t, s, 1, time.Minute))
	}
	announce(t, cfg, ids...)
	work := func(context.Context, store.Job) error { time.Sleep(20 * time.Millisecond); return nil }
	start(t, consume(t, cfg), s, testConfig(), work)
	for _, name := range []string{"b", "c", "d"} {
		wc := testConfig()
		wc.ID = name
		stop := start(t, consume(t, cfg), s, wc, work)
		time.Sleep(200 * time.Millisecond)
		stop()
	}
	for _, id := range ids {
		if job := waitStatus(t, s, id, store.StatusSucceeded); job.FencingToken != 1 {
			t.Errorf("job %s was claimed %d times", id, job.FencingToken)
		}
	}
}
