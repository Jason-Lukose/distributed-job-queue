// Package queue carries job announcements through Kafka.
//
// A message holds only a job ID and means "this job may be ready." PostgreSQL
// decides whether it is, so a late or repeated message does no harm, and the
// scheduler replaces a lost one.
package queue

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Partitions caps how many workers can receive messages at once, because each
// partition belongs to one worker. Each lane has this many. Twelve divides evenly among 2, 3, 4, or 6.
const Partitions = 12

// sendRetries is how often one send is retried within its time limit. The
// outbox keeps the messages, so giving up only means trying again later.
const sendRetries = 6

// Priorities, with the same values as in the API and the database.
const (
	Low    int16 = 1
	Normal int16 = 2
	High   int16 = 3
)

// lanes lists the topics, one for each priority. While all have messages
// waiting, a worker takes them in proportion to their shares. Every lane has a
// share, so none can starve. The normal lane has no suffix because it was once
// the only topic: during an upgrade, old and new versions share it.
var lanes = []struct {
	priority int16
	suffix   string
	share    int
}{
	{High, ".high", 6},
	{Normal, "", 3},
	{Low, ".low", 1},
}

const (
	sendTimeout   = 10 * time.Second
	repairTimeout = 10 * time.Second
	commitTimeout = 5 * time.Second
	errorPause    = 500 * time.Millisecond
	// idlePause is how often an idle worker looks at the lanes. Looking reads
	// this program's memory only: the clients fetch from Kafka by themselves.
	idlePause = 20 * time.Millisecond
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// Config names the Kafka cluster, topics, and worker groups.
type Config struct {
	Brokers []string
	// TLS encrypts connections and proves to Kafka who this is. Nil means none.
	TLS *tls.Config
	// Topic and Group name the normal lane. The others add a suffix to both.
	Topic string
	Group string
	// Replicas is how many copies of each message Kafka keeps.
	Replicas int16
}

// Topics returns the topic of every lane.
func (c Config) Topics() []string {
	names := make([]string, len(lanes))
	for i, l := range lanes {
		names[i] = c.Topic + l.suffix
	}
	return names
}

// EnsureTopics creates missing topics and checks their partition counts. It is
// safe to repeat. Kafka keeps messages for a limited time; that is enough,
// since PostgreSQL can recreate any of them.
func EnsureTopics(ctx context.Context, cfg Config) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS),
		// Otherwise a reply from before the topic was visible is reused for 5 s.
		kgo.MetadataMinAge(50*time.Millisecond))
	if err != nil {
		return err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	for _, topic := range cfg.Topics() {
		if err := ensureTopic(ctx, admin, topic, cfg.Replicas); err != nil {
			return err
		}
	}
	return nil
}

func ensureTopic(ctx context.Context, admin *kadm.Client, topic string, replicas int16) error {
	if _, err := admin.CreateTopic(ctx, Partitions, replicas, nil, topic); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	// A new topic can take a moment to become visible.
	for {
		topics, err := admin.ListTopics(ctx, topic)
		if err != nil {
			return fmt.Errorf("list topic: %w", err)
		}
		if t := topics[topic]; t.Err == nil && len(t.Partitions) > 0 {
			if len(t.Partitions) != Partitions {
				return fmt.Errorf("topic %s has %d partitions, want %d", topic, len(t.Partitions), Partitions)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("topic %s did not become ready: %w", topic, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Message announces one job.
type Message struct {
	JobID    string
	Priority int16
}

// Producer sends announcements.
type Producer struct {
	client *kgo.Client
	cfg    Config
}

// NewProducer returns a Producer. It connects when first used.
func NewProducer(cfg Config) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS),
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
// some may still have been stored. If Kafka has lost a topic, Send recreates
// it, so that a later call can succeed.
func (p *Producer) Send(ctx context.Context, messages []Message) error {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	records := make([]*kgo.Record, len(messages))
	for i, m := range messages {
		records[i] = &kgo.Record{Topic: p.cfg.Topic + suffix(m.Priority), Value: []byte(m.JobID)}
	}
	if err := p.client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		if errors.Is(err, kerr.UnknownTopicID) || errors.Is(err, kerr.UnknownTopicOrPartition) {
			// The client never follows a recreated topic unless told to forget
			// the old one.
			p.client.PurgeTopicsFromProducing(p.cfg.Topics()...)
			// The failed send may have used up its own time.
			repairCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), repairTimeout)
			defer cancel()
			err = errors.Join(err, EnsureTopics(repairCtx, p.cfg))
		}
		return fmt.Errorf("send to Kafka: %w", err)
	}
	return nil
}

// suffix falls back to the normal lane, which every version reads.
func suffix(priority int16) string {
	for _, l := range lanes {
		if l.priority == priority {
			return l.suffix
		}
	}
	return ""
}

// Close stops the producer.
func (p *Producer) Close() { p.client.Close() }

// Consumer receives announcements as one member of the worker groups.
type Consumer struct {
	lanes []*lane
	log   *slog.Logger
}

// lane reads one topic. Each has a client of its own, because one client
// cannot be asked for messages from a chosen topic.
type lane struct {
	client *kgo.Client
	topic  string
	share  int
	// credit decides whose turn it is; see pick.
	credit int
	// behind is set when a commit failed, so that Next tries it again.
	behind bool
}

// NewConsumer joins the groups. Offsets are committed only by Batch.Done.
func NewConsumer(cfg Config, log *slog.Logger) (*Consumer, error) {
	c := &Consumer{log: log}
	for _, l := range lanes {
		client, err := kgo.NewClient(
			kgo.SeedBrokers(cfg.Brokers...), kgo.DialTLSConfig(cfg.TLS),
			kgo.ConsumerGroup(cfg.Group+l.suffix),
			kgo.ConsumeTopics(cfg.Topic+l.suffix),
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
			c.Close()
			return nil, err
		}
		c.lanes = append(c.lanes, &lane{client: client, topic: cfg.Topic + l.suffix, share: l.share})
	}
	return c, nil
}

// Batch is a set of announced jobs.
type Batch struct {
	JobIDs []string
	// Done tells Kafka the batch is handled. Call it only once PostgreSQL has
	// recorded the claims; until then Kafka will deliver the batch again to
	// whoever takes over the partition.
	Done func(context.Context) error
}

// Next waits for messages and returns at most limit of them, divided among the
// lanes by share. The previous batch must be handled first; if its commit
// failed, Next tries that again, so that Kafka does not count finished work as
// waiting. Messages beyond the limit stay uncommitted, so they still count as
// waiting work. It returns an empty batch when ctx ends or after an error,
// which it logs.
func (c *Consumer) Next(ctx context.Context, limit int) Batch {
	stuck := false
	for _, l := range c.lanes {
		stuck = l.behind && l.commit(ctx) != nil || stuck
	}
	// If a commit failed again, look for messages only briefly before retrying.
	giveUp := time.Now().Add(errorPause)
	for {
		records, used, failed := c.take(limit)
		if len(records) > 0 {
			return c.batch(records, used)
		}
		if failed { // do not spin while Kafka is unwell
			pause(ctx, errorPause)
		}
		if failed || ctx.Err() != nil || stuck && time.Now().After(giveUp) {
			return c.batch(nil, nil)
		}
		pause(ctx, idlePause)
	}
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// take returns up to limit messages that have already arrived, the lanes they
// came from, and whether any lane reported an error.
func (c *Consumer) take(limit int) (records []*kgo.Record, used []*lane, failed bool) {
	open := slices.Clone(c.lanes) // lanes that may have more
	for len(records) < limit && len(open) > 0 {
		l := pick(open)
		// Without a context, this returns at once with what is there.
		fetches := l.client.PollRecords(nil, 1) //nolint:staticcheck // as documented
		if errs := fetches.Errors(); len(errs) > 0 {
			failed = true
			c.report(l, errs)
		}
		got := fetches.Records()
		if len(got) == 0 {
			open = slices.DeleteFunc(open, func(o *lane) bool { return o == l })
			continue
		}
		pay(open, l)
		records = append(records, got...)
		if !slices.Contains(used, l) {
			used = append(used, l)
		}
	}
	return records, used, failed
}

// pick chooses the lane whose turn is next: the one with the most credit after
// each has earned its share. Nothing changes until take calls pay, so a lane
// that is empty for a moment between two fetches keeps its place.
func pick(open []*lane) *lane {
	return slices.MaxFunc(open, func(a, b *lane) int { return cmp.Compare(a.credit+a.share, b.credit+b.share) })
}

// pay records a turn. Every open lane earns its share, and the one that had the
// turn pays the sum. Turns therefore follow the shares exactly, and are spread
// out instead of coming in blocks.
func pay(open []*lane, turn *lane) {
	for _, l := range open {
		l.credit += l.share
		turn.credit -= l.share
	}
}

func (c *Consumer) report(l *lane, errs []kgo.FetchError) {
	c.log.Warn("fetch failed", "topic", l.topic, "partition", errs[0].Partition, "error", errs[0].Err, "errors", len(errs))
	if slices.ContainsFunc(errs, func(e kgo.FetchError) bool { return errors.Is(e.Err, kerr.UnknownTopicID) }) {
		// As in Send: forget the old topic to follow the new one.
		c.log.Warn("topic was recreated, joining the new one", "topic", l.topic)
		l.client.PurgeTopicsFromConsuming(l.topic)
		l.client.AddConsumeTopics(l.topic)
	}
}

func (c *Consumer) batch(records []*kgo.Record, used []*lane) Batch {
	b := Batch{Done: func(ctx context.Context) error {
		// At the same time, so that a stop takes no longer when Kafka is down.
		errs := make([]error, len(used))
		var commits sync.WaitGroup
		for i, l := range used {
			commits.Go(func() { errs[i] = l.commit(ctx) })
		}
		commits.Wait()
		return errors.Join(errs...)
	}}
	for _, r := range records {
		// One malformed message must not block its partition forever.
		if !uuidPattern.Match(r.Value) {
			c.log.Error("ignoring malformed message", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset)
			continue
		}
		b.JobIDs = append(b.JobIDs, string(r.Value))
	}
	return b
}

// commit covers every message returned so far, not only the last batch, so one
// success makes up for all earlier failures. All of them have been handled,
// because Next is not called before the previous batch is.
func (l *lane) commit(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	err := l.client.CommitUncommittedOffsets(ctx)
	l.behind = err != nil
	if err != nil {
		return fmt.Errorf("commit offsets of %s: %w", l.topic, err)
	}
	return nil
}

// Close leaves the groups, so other workers take over the partitions at once
// instead of waiting for a timeout.
func (c *Consumer) Close() {
	var left sync.WaitGroup
	for _, l := range c.lanes {
		left.Go(l.client.Close)
	}
	left.Wait()
}
