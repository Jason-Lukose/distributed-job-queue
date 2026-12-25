// Package publisher moves announcements from the PostgreSQL outbox to Kafka.
package publisher

import (
	"context"
	"log/slog"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

const (
	batchSize = 500
	// Longer than one send may take, so a slow send still gets to commit.
	batchTimeout = 30 * time.Second
)

// Sender delivers announcements. It returns nil only if all were stored.
type Sender interface {
	Send(ctx context.Context, jobIDs []string) error
}

// Publisher runs until told to stop. Any number can run at once.
type Publisher struct {
	store  *store.Store
	sender Sender
	log    *slog.Logger
	// poll is the wait when the outbox is empty; retryWait is the wait after
	// an error, such as Kafka being down.
	poll, retryWait time.Duration
}

// New returns a Publisher.
func New(s *store.Store, sender Sender, poll, retryWait time.Duration, log *slog.Logger) *Publisher {
	return &Publisher{store: s, sender: sender, poll: poll, retryWait: retryWait, log: log}
}

// Run publishes until ctx ends, finishing the batch it is on.
func (p *Publisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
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
	return p.store.PublishOutbox(ctx, batchSize, p.sender.Send)
}
