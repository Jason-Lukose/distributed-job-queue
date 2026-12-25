// Package publisher moves announcements from the PostgreSQL outbox to Kafka.
package publisher

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/Jason-Lukose/distributed-job-queue/internal/ops"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/tracing"
)

const (
	batchSize = 500
	// Longer than one send may take, so a slow send still gets to commit.
	batchTimeout = 30 * time.Second
)

// Sender delivers announcements. It returns nil only if all were stored.
type Sender interface {
	Send(ctx context.Context, messages []queue.Message) error
}

// Publisher runs until told to stop. Any number can run at once.
type Publisher struct {
	store  *store.Store
	sender Sender
	log    *slog.Logger
	// poll is the wait when the outbox is empty; retryWait is the wait after
	// an error, such as Kafka being down.
	poll, retryWait time.Duration
	pulse           *ops.Pulse
}

// New returns a Publisher.
func New(s *store.Store, sender Sender, poll, retryWait time.Duration, log *slog.Logger) *Publisher {
	return &Publisher{store: s, sender: sender, poll: poll, retryWait: retryWait, log: log, pulse: ops.NewPulse(2*batchTimeout + retryWait)}
}

// Health returns an error if the publisher has hung.
func (p *Publisher) Health() error { return p.pulse.Check() }

// Run publishes until ctx ends, finishing the batch it is on.
func (p *Publisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		p.pulse.Beat()
		wait := p.poll
		switch n, err := p.publish(ctx); {
		case err != nil:
			// The rows are still in the outbox, so nothing is lost by waiting.
			p.log.Error("publish failed, will try again", "error", err)
			wait = p.retryWait
		case n == batchSize:
			continue // there is probably more
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

func (p *Publisher) publish(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	defer cancel()
	return p.store.PublishOutbox(ctx, batchSize, p.send)
}

// send adds a span to each job's trace once Kafka has the message. Failed tries
// add none, or an outage would add hundreds to the same few traces.
func (p *Publisher) send(ctx context.Context, batch []store.Announcement) error {
	messages := make([]queue.Message, len(batch))
	for i, a := range batch {
		messages[i] = queue.Message{JobID: a.JobID, Priority: a.Priority}
	}
	started := time.Now()
	if err := p.sender.Send(ctx, messages); err != nil {
		return err
	}
	for _, a := range batch {
		_, span := tracing.Start(ctx, a.TraceParent, "announce job", trace.SpanKindProducer,
			trace.WithTimestamp(started), trace.WithAttributes(attribute.String("job.id", a.JobID)))
		span.End()
	}
	return nil
}
