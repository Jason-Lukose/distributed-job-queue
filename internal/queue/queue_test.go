package queue_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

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

func send(t *testing.T, cfg queue.Config, ids ...string) {
	t.Helper()
	p, err := queue.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Send(testContext(t), ids); err != nil {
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
		if err := queue.EnsureTopic(ctx, cfg, 1); err != nil {
			t.Fatal(err)
		}
	}
	// A topic with another partition count must be reported, not accepted.
	other := testkafka.New(t)
	client, err := kgo.NewClient(kgo.SeedBrokers(other.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := kadm.NewClient(client).CreateTopic(ctx, 3, 1, nil, other.Topic); err != nil {
		t.Fatal(err)
	}
	if err := queue.EnsureTopic(ctx, other, 1); err == nil {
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
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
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
