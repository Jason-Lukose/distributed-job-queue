package queue_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Lukose/distributed-job-queue/internal/devcerts"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testkafka"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func jobID(n int) string { return fmt.Sprintf("0190a000-0000-7000-8000-%012d", n) }

func messages(priority int16, ids ...string) []queue.Message {
	out := make([]queue.Message, len(ids))
	for i, id := range ids {
		out[i] = queue.Message{JobID: id, Priority: priority}
	}
	return out
}

func send(t *testing.T, cfg queue.Config, ids ...string) {
	t.Helper()
	sendWith(t, cfg, queue.Normal, ids...)
}

func sendWith(t *testing.T, cfg queue.Config, priority int16, ids ...string) {
	t.Helper()
	p, err := queue.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Send(testContext(t), messages(priority, ids...)); err != nil {
		t.Fatal(err)
	}
}

func consumer(t *testing.T, cfg queue.Config) *queue.Consumer {
	t.Helper()
	c, err := queue.NewConsumer(cfg, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestTopicSetup(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.New(t)
	for range 2 { // safe to repeat
		if err := queue.EnsureTopics(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	// A topic with another partition count must be reported, not accepted.
	other := testkafka.New(t)
	client, err := kgo.NewClient(kgo.SeedBrokers(other.Brokers...), kgo.DialTLSConfig(other.TLS))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := kadm.NewClient(client).CreateTopic(ctx, 3, 1, nil, other.Topic); err != nil {
		t.Fatal(err)
	}
	if err := queue.EnsureTopics(ctx, other); err == nil {
		t.Error("accepted a topic with 3 partitions")
	}
}

func TestSendReachesEveryPartitionEvenly(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.WithTopic(t)
	var ids []string
	for i := range 10 * queue.Partitions {
		ids = append(ids, jobID(i))
	}
	send(t, cfg, ids...)
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, cfg.Topic)
	if err != nil {
		t.Fatal(err)
	}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset != 10 {
			t.Errorf("partition %d has %d messages, want 10", o.Partition, o.Offset)
		}
	})
}

func TestUncommittedMessagesComeBack(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.WithTopic(t)
	send(t, cfg, jobID(1))

	first := consumer(t, cfg)
	if got := first.Next(ctx, 10); !slices.Equal(got.JobIDs, []string{jobID(1)}) {
		t.Fatalf("got %v", got.JobIDs)
	}
	first.Close() // without Done, like a crash

	second := consumer(t, cfg)
	batch := second.Next(ctx, 10)
	if !slices.Equal(batch.JobIDs, []string{jobID(1)}) {
		t.Fatalf("message did not come back: %v", batch.JobIDs)
	}
	if err := batch.Done(ctx); err != nil {
		t.Fatal(err)
	}
	second.Close()

	send(t, cfg, jobID(2))
	if got := consumer(t, cfg).Next(ctx, 10); !slices.Equal(got.JobIDs, []string{jobID(2)}) {
		t.Errorf("after commit got %v, want only the new message", got.JobIDs)
	}
}

func TestMalformedMessageIsSkipped(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.WithTopic(t)
	send(t, cfg, "not a job", "", jobID(1))
	c := consumer(t, cfg)
	var got []string
	for len(got) == 0 && ctx.Err() == nil {
		batch := c.Next(ctx, 1)
		got = append(got, batch.JobIDs...)
		if err := batch.Done(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []string{jobID(1)}) {
		t.Errorf("got %v", got)
	}
}

// Kafka may lose its disk, or someone may recreate the topic. Programs that are
// already running must carry on without a restart.
func TestRecoversFromRecreatedTopic(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.WithTopic(t)
	p, err := queue.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	c := consumer(t, cfg)
	receive := func(want string) {
		t.Helper()
		for ctx.Err() == nil {
			batch := c.Next(ctx, 10)
			if err := batch.Done(ctx); err != nil {
				t.Log(err)
			}
			if slices.Contains(batch.JobIDs, want) {
				return
			}
		}
		t.Fatalf("never received %s", want)
	}
	if err := p.Send(ctx, messages(queue.Normal, jobID(1))); err != nil {
		t.Fatal(err)
	}
	receive(jobID(1))

	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := kadm.NewClient(client).DeleteTopic(ctx, cfg.Topic); err != nil {
		t.Fatal(err)
	}
	// Send itself recreates the topic, though its first tries fail.
	for err = p.Send(ctx, messages(queue.Normal, jobID(2))); err != nil && ctx.Err() == nil; err = p.Send(ctx, messages(queue.Normal, jobID(2))) {
		t.Log(err)
	}
	receive(jobID(2))
}

// If the last commit of a quiet topic failed and nobody tried again, finished
// work would count as waiting until the next message, and mislead autoscaling.
func TestFailedCommitIsRetried(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.WithTopic(t)
	send(t, cfg, jobID(1))
	c := consumer(t, cfg)
	batch := c.Next(ctx, 10)
	dead, cancel := context.WithCancel(ctx)
	cancel()
	if err := batch.Done(dead); err == nil {
		t.Fatal("the commit was meant to fail")
	}
	if n := committed(t, cfg); n != 0 {
		t.Fatalf("committed %d messages too early", n)
	}
	// No new message arrives.
	idle, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	c.Next(idle, 10)
	if n := committed(t, cfg); n != 1 {
		t.Errorf("committed %d messages, want 1", n)
	}
}

// Success on one partition must not hide an earlier failure on another.
func TestLaterCommitCoversEarlierFailure(t *testing.T) {
	t.Parallel()
	ctx, cfg := testContext(t), testkafka.WithTopic(t)
	const n = 24 // enough to use several partitions
	ids := make([]string, n)
	for i := range ids {
		ids[i] = jobID(i)
	}
	send(t, cfg, ids...)
	c := consumer(t, cfg)
	dead, cancel := context.WithCancel(ctx)
	cancel()
	got := 0
	for got < n-1 {
		batch := c.Next(ctx, n-1-got)
		got += len(batch.JobIDs)
		if err := batch.Done(dead); err == nil {
			t.Fatal("the commit was meant to fail")
		}
		c.ForgetFailure()
	}
	if err := c.Next(ctx, 1).Done(ctx); err != nil {
		t.Fatal(err)
	}
	if got := committed(t, cfg); got != n {
		t.Errorf("committed %d messages, want %d", got, n)
	}
}

func committed(t *testing.T, cfg queue.Config) (n int64) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, group := range []string{cfg.Group + ".high", cfg.Group, cfg.Group + ".low"} {
		offsets, err := kadm.NewClient(client).FetchOffsets(testContext(t), group)
		if err != nil {
			t.Fatal(err)
		}
		offsets.Each(func(o kadm.OffsetResponse) { n += max(o.At, 0) })
	}
	return n
}

// Kafka holds no secrets, but whoever can write to it can make workers busy.
func TestKafkaRefusesStrangers(t *testing.T) {
	t.Parallel()
	cfg := testkafka.WithTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ping := func(secure *tls.Config) error {
		client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(secure), kgo.RequestRetries(0))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		return client.Ping(ctx)
	}
	if err := ping(cfg.TLS); err != nil {
		t.Fatalf("our own certificate: %v", err)
	}
	ca, err := devcerts.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	files, err := ca.Write(t.TempDir(), "stranger", -1)
	if err != nil {
		t.Fatal(err)
	}
	stranger, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	stranger.RootCAs = cfg.TLS.RootCAs // it knows Kafka, but Kafka does not know it
	for name, secure := range map[string]*tls.Config{
		"unencrypted":         nil,
		"no certificate":      {RootCAs: cfg.TLS.RootCAs, MinVersion: tls.VersionTLS13},
		"unknown certificate": stranger,
	} {
		if err := ping(secure); err == nil {
			t.Errorf("%s: Kafka answered", name)
		}
	}
	if ctx.Err() != nil {
		t.Error("refused only by running out of time, which proves nothing")
	}
}
