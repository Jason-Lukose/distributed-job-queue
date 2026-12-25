// Package queue carries job announcements through Kafka.
//
// A message holds only a job ID and means "this job may be ready." PostgreSQL
// decides whether it is, so a late or repeated message does no harm, and the
// scheduler replaces a lost one.
package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Partitions caps how many workers can receive messages at once, because each
// partition belongs to one worker. Twelve divides evenly among 2, 3, 4, or 6.
const Partitions = 12

// sendRetries is how often one send is retried within its time limit. The
// outbox keeps the messages, so giving up only means trying again later.
const sendRetries = 6

const (
	sendTimeout   = 10 * time.Second
	repairTimeout = 10 * time.Second
	commitTimeout = 5 * time.Second
	errorPause    = 500 * time.Millisecond
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// Config names the Kafka cluster, topic, and worker group.
type Config struct {
	Brokers []string
	Topic   string
	Group   string
	// Replicas is how many copies of each message Kafka keeps.
	Replicas int16
}

// EnsureTopic creates the topic if needed and checks its partition count. It
// is safe to repeat. Kafka keeps messages for a limited time; that is enough,
// since PostgreSQL can recreate any of them.
func EnsureTopic(ctx context.Context, cfg Config) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(ctx, Partitions, cfg.Replicas, nil, cfg.Topic); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic: %w", err)
	}
	// A new topic can take a moment to become visible.
	for {
		topics, err := admin.ListTopics(ctx, cfg.Topic)
		if err != nil {
			return fmt.Errorf("list topic: %w", err)
		}
		if t := topics[cfg.Topic]; t.Err == nil && len(t.Partitions) > 0 {
			if len(t.Partitions) != Partitions {
				return fmt.Errorf("topic %s has %d partitions, want %d", cfg.Topic, len(t.Partitions), Partitions)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("topic %s did not become ready: %w", cfg.Topic, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Producer sends announcements.
type Producer struct {
	client *kgo.Client
	cfg    Config
}

// NewProducer returns a Producer. It connects when first used.
func NewProducer(cfg Config) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Spread jobs evenly, so no worker gets a whole batch.
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),
		// Repeats are harmless here. Kafka's own duplicate protection would
		// make a send that times out during an outage impossible to abandon.
		kgo.DisableIdempotentWrite(),
		kgo.RecordDeliveryTimeout(sendTimeout),
		// Notice a lost topic quickly instead of retrying until the timeout.
		kgo.RecordRetries(sendRetries),
		kgo.UnknownTopicRetries(sendRetries),
		kgo.MetadataMinAge(time.Second),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, cfg: cfg}, nil
}

// Send returns nil only once Kafka has stored every message. After an error,
// some may still have been stored. If Kafka has lost the topic, Send recreates
// it, so that a later call can succeed.
func (p *Producer) Send(ctx context.Context, jobIDs []string) error {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	records := make([]*kgo.Record, len(jobIDs))
	for i, id := range jobIDs {
		records[i] = &kgo.Record{Topic: p.cfg.Topic, Value: []byte(id)}
	}
	if err := p.client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		if errors.Is(err, kerr.UnknownTopicID) || errors.Is(err, kerr.UnknownTopicOrPartition) {
			// The client never follows a recreated topic unless told to forget
			// the old one.
			p.client.PurgeTopicsFromProducing(p.cfg.Topic)
			// The failed send may have used up its own time.
			repairCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), repairTimeout)
			defer cancel()
			err = errors.Join(err, EnsureTopic(repairCtx, p.cfg))
		}
		return fmt.Errorf("send to Kafka: %w", err)
	}
	return nil
}

// Close stops the producer.
func (p *Producer) Close() { p.client.Close() }

// Consumer receives announcements as one member of the worker group.
type Consumer struct {
	client *kgo.Client
	topic  string
	log    *slog.Logger
	// behind is set when a commit failed, so that Next tries it again.
	behind bool
}

// NewConsumer joins the group. Offsets are committed only by Batch.Done.
func NewConsumer(cfg Config, log *slog.Logger) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		// How long a crashed worker's share of messages waits before others
		// take it over. The default is 45 seconds.
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
		// Needed to notice that the topic was recreated.
		kgo.KeepRetryableFetchErrors(),
		// A group with no saved position must not skip what is waiting.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, err
	}
	return &Consumer{client: client, topic: cfg.Topic, log: log}, nil
}

// Batch is a set of announced jobs.
type Batch struct {
	JobIDs []string
	// Done tells Kafka the batch is handled. Call it only once PostgreSQL has
	// recorded the claims; until then Kafka will deliver the batch again to
	// whoever takes over the partition.
	Done func(context.Context) error
}

// Next waits for messages and returns at most limit of them. The previous batch
// must be handled first; if its commit failed, Next tries that again, so that
// Kafka does not count finished work as waiting. Messages beyond
// the limit stay uncommitted, so they still count as waiting work. It returns
// an empty batch when ctx ends or after an error, which it logs.
func (c *Consumer) Next(ctx context.Context, limit int) Batch {
	pollCtx := ctx
	if c.behind {
		if err := c.commit(ctx); err != nil {
			// Look for messages only briefly, then try again.
			var cancel context.CancelFunc
			pollCtx, cancel = context.WithTimeout(ctx, errorPause)
			defer cancel()
		}
	}
	fetches := c.client.PollRecords(pollCtx, limit)
	records := fetches.Records()
	if errs := fetches.Errors(); len(errs) > 0 && pollCtx.Err() == nil {
		c.log.Warn("fetch failed", "partition", errs[0].Partition, "error", errs[0].Err, "errors", len(errs))
		if slices.ContainsFunc(errs, func(e kgo.FetchError) bool { return errors.Is(e.Err, kerr.UnknownTopicID) }) {
			// As in Send: forget the old topic to follow the new one.
			c.log.Warn("topic was recreated, joining the new one")
			c.client.PurgeTopicsFromConsuming(c.topic)
			c.client.AddConsumeTopics(c.topic)
		}
		if len(records) == 0 {
			select { // do not spin while Kafka is unwell
			case <-ctx.Done():
			case <-time.After(errorPause):
			}
		}
	}
	b := Batch{Done: func(ctx context.Context) error {
		if len(records) == 0 {
			return nil
		}
		return c.commit(ctx)
	}}
	for _, r := range records {
		// One malformed message must not block its partition forever.
		if !uuidPattern.Match(r.Value) {
			c.log.Error("ignoring malformed message", "partition", r.Partition, "offset", r.Offset)
			continue
		}
		b.JobIDs = append(b.JobIDs, string(r.Value))
	}
	return b
}

// commit covers every message returned so far, not only the last batch, so one
// success makes up for all earlier failures. All of them have been handled,
// because Next is not called before the previous batch is.
func (c *Consumer) commit(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	err := c.client.CommitUncommittedOffsets(ctx)
	c.behind = err != nil
	if err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	return nil
}

// Close leaves the group, so other workers take over the partitions at once
// instead of waiting for a timeout.
func (c *Consumer) Close() { c.client.Close() }
