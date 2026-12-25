// Package worker claims jobs, runs their handlers, and records the results.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/Jason-Lukose/distributed-job-queue/internal/handlers"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/tracing"
)

// Reasons a running handler is told to stop.
var (
	errTimeout  = errors.New("timed out")
	errShutdown = errors.New("worker shutting down")
	errLost     = errors.New("lease lost or job cancelled")
)

// Config sets a worker's limits and timings.
type Config struct {
	ID          string
	Concurrency int
	Lease       time.Duration
	// Heartbeat is how often a lease is renewed. It must be well under Lease,
	// so one missed beat is harmless.
	Heartbeat time.Duration
	// RetryWait is the pause before trying to claim again after an error.
	RetryWait time.Duration
	// ShutdownGrace is how long running jobs get to finish after shutdown starts.
	ShutdownGrace time.Duration
	// StopGrace is how long a handler gets to return once told to stop.
	StopGrace   time.Duration
	BackoffBase time.Duration
	BackoffMax  time.Duration
}

// Validate reports settings that would make leases unsafe.
func (c Config) Validate() error {
	switch {
	case c.ID == "":
		return errors.New("worker ID is required")
	case c.Concurrency < 1:
		return errors.New("concurrency must be at least 1")
	case c.Heartbeat <= 0 || c.Lease < 3*c.Heartbeat:
		return errors.New("lease must be at least three heartbeats")
	case c.RetryWait <= 0 || c.BackoffBase <= 0 || c.BackoffMax < c.BackoffBase:
		return errors.New("retry and backoff times must be positive, and maximum backoff at least the base")
	}
	return nil
}

// Source announces jobs that may be ready.
type Source interface {
	// Next waits for announcements and returns at most limit.
	Next(ctx context.Context, limit int) queue.Batch
	// Close stops receiving. Batches that were not Done go to other workers.
	Close()
}

// Worker runs jobs until told to stop.
type Worker struct {
	cfg      Config
	source   Source
	store    *store.Store
	handlers map[string]handlers.Func
	log      *slog.Logger
	// abandon closes when running jobs must be given back.
	abandon chan struct{}
}

// New returns a Worker, which closes src when it stops. The config must already
// be valid.
func New(cfg Config, src Source, s *store.Store, h map[string]handlers.Func, log *slog.Logger) *Worker {
	return &Worker{cfg: cfg, source: src, store: s, handlers: h, log: log.With("worker", cfg.ID), abandon: make(chan struct{})}
}

// Run works until ctx ends, then stops claiming, lets running jobs finish
// within ShutdownGrace, and releases the rest. Call it once.
func (w *Worker) Run(ctx context.Context) {
	var jobs sync.WaitGroup
	slots := make(chan struct{}, w.cfg.Concurrency) // holds one entry per running job
	for {
		// Wait for a free slot before asking for work. Jobs this worker cannot
		// start yet stay in Kafka, where they count as waiting.
		select {
		case <-ctx.Done():
		case slots <- struct{}{}:
			<-slots
		}
		if ctx.Err() != nil {
			break
		}
		// Only this loop fills slots, so the free ones stay free.
		batch := w.source.Next(ctx, w.cfg.Concurrency-len(slots))
		claimed, leaseEnds, ok := w.claim(ctx, batch.JobIDs)
		if !ok {
			break // never claimed, so not Done: another worker will get these
		}
		for _, job := range claimed {
			slots <- struct{}{}
			jobs.Go(func() {
				w.execute(job, leaseEnds)
				<-slots
			})
		}
		// The claims are committed, so Kafka may forget the messages. If this
		// fails they come again and are found to be already claimed.
		if err := batch.Done(context.WithoutCancel(ctx)); err != nil {
			w.log.Warn("could not commit offsets", "error", err)
		}
	}

	// Leave now, so that other workers get this one's share while it finishes.
	// Leaving can hang if Kafka is down, and must not use up the grace period.
	left := make(chan struct{})
	go func() { w.source.Close(); close(left) }()
	defer func() {
		select {
		case <-left:
		case <-time.After(w.cfg.StopGrace):
		}
	}()
	w.log.Info("shutting down", "running", len(slots))
	finished := make(chan struct{})
	go func() { jobs.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(w.cfg.ShutdownGrace):
		close(w.abandon)
		select {
		case <-finished:
		case <-time.After(w.cfg.StopGrace + w.cfg.Lease):
			w.log.Error("some handlers did not stop")
		}
	}
}

// claim leases the announced jobs, trying until PostgreSQL answers. It returns
// when the leases end, and false if shutdown came first.
func (w *Worker) claim(ctx context.Context, ids []string) ([]store.Job, time.Time, bool) {
	for len(ids) > 0 {
		// PostgreSQL starts the lease after this moment, so measuring from here
		// never makes the worker believe it has longer than it does.
		leaseEnds := time.Now().Add(w.cfg.Lease)
		// Giving up on a claim is costly: PostgreSQL may have committed it,
		// leaving the job leased with nobody running it. So shutdown does not
		// interrupt a claim, and the reply is useful until much of the lease
		// has passed.
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.Lease/2)
		jobs, err := w.store.Claim(claimCtx, w.cfg.ID, w.cfg.Lease, ids)
		cancel()
		if err == nil {
			return jobs, leaseEnds, true
		}
		w.log.Error("claim failed, will try again", "error", err)
		select {
		case <-ctx.Done():
			return nil, time.Time{}, false
		case <-time.After(w.cfg.RetryWait):
		}
	}
	return nil, time.Time{}, true
}

// execute runs one attempt and records its result. It returns only when the
// handler has returned, so a stuck handler keeps its slot and the concurrency
// limit stays true.
func (w *Worker) execute(job store.Job, leaseEnds time.Time) {
	log := w.log.With("job", job.ID, "type", job.Type, "token", job.FencingToken)

	stopCtx, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	ctx, cancel := context.WithTimeoutCause(stopCtx, job.Timeout, errTimeout)
	defer cancel()
	ctx, span := tracing.Start(ctx, job.TraceParent, "run "+job.Type, trace.SpanKindConsumer,
		trace.WithAttributes(attribute.String("job.id", job.ID), attribute.Int64("job.fencing_token", job.FencingToken),
			attribute.Int("job.attempt", int(job.AttemptCount))))
	if id := span.SpanContext().TraceID(); id.IsValid() {
		log = log.With("trace", id.String())
	}

	result := make(chan error, 1)
	go func() { result <- w.call(ctx, job) }()

	beat := time.NewTicker(w.cfg.Heartbeat)
	defer beat.Stop()
	abandon, stopping := w.abandon, ctx.Done()
	var giveUp <-chan time.Time
	for {
		select {
		case err := <-result:
			endSpan(span, w.record(ctx, job, err, leaseEnds, log))
			return
		case <-beat.C:
			leaseEnds = w.beat(job, leaseEnds, stop, log)
		case <-abandon:
			abandon = nil
			stop(errShutdown)
		case <-stopping:
			stopping = nil
			giveUp = time.After(w.cfg.StopGrace)
		case <-giveUp:
			log.Error("handler ignored its stop signal", "reason", context.Cause(ctx))
			// Give the job up now instead of holding its lease forever.
			endSpan(span, w.record(ctx, job, context.Cause(ctx), leaseEnds, log))
			<-result //nolint:errcheck // too late to record; this only holds the slot
			return
		}
	}
}

const succeeded = "succeeded"

// endSpan describes the attempt by its outcome only. The error's text may quote
// the payload, which must not reach the traces.
func endSpan(span trace.Span, outcome string) {
	span.SetAttributes(attribute.String("job.outcome", outcome))
	if outcome != succeeded {
		span.SetStatus(codes.Error, outcome)
	}
	span.End()
}

// call runs the handler and turns a panic into an ordinary, retryable error.
func (w *Worker) call(ctx context.Context, job store.Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	h, ok := w.handlers[job.Type]
	if !ok {
		return handlers.Permanent(fmt.Errorf("no handler for type %q", job.Type))
	}
	return h(ctx, job)
}

// beat extends the lease and returns when it now ends. If the job is gone, or
// PostgreSQL has been unreachable for a whole lease, it stops the handler.
func (w *Worker) beat(job store.Job, leaseEnds time.Time, stop context.CancelCauseFunc, log *slog.Logger) time.Time {
	// Measured from before the call, so the local estimate is never late.
	started := time.Now()
	// A third of the lease leaves time for another try if this one fails.
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.Lease/3)
	defer cancel()
	err := w.store.Heartbeat(ctx, job.ID, job.FencingToken, w.cfg.Lease)
	switch {
	case err == nil:
		return started.Add(w.cfg.Lease)
	case errors.Is(err, store.ErrStaleLease):
		stop(errLost)
	case time.Now().After(leaseEnds):
		log.Error("lease expired while PostgreSQL was unreachable", "error", err)
		stop(errLost)
	default:
		log.Warn("heartbeat failed, will try again", "error", err)
	}
	return leaseEnds
}

// record writes the result, retrying database errors for as long as the lease
// could still be valid. It returns what became of the attempt.
func (w *Worker) record(ctx context.Context, job store.Job, result error, leaseEnds time.Time, log *slog.Logger) string {
	cause := context.Cause(ctx)
	if errors.Is(cause, errLost) {
		log.Warn("stopped: lease lost or job cancelled")
		return "lease lost or job cancelled"
	}
	backoff := w.backoff(job.AttemptCount)
	write := func(ctx context.Context) (string, error) {
		switch {
		case result == nil:
			return succeeded, w.store.Complete(ctx, job.ID, job.FencingToken)
		case errors.Is(cause, errShutdown):
			return "released", w.store.Release(ctx, job.ID, job.FencingToken)
		case errors.Is(cause, errTimeout):
			result = fmt.Errorf("timed out after %s", job.Timeout)
		}
		status, err := w.store.Fail(ctx, job.ID, job.FencingToken, result.Error(), handlers.IsPermanent(result), backoff)
		return "failed, now " + string(status), err
	}

	recordCtx, cancel := context.WithDeadline(context.Background(), leaseEnds)
	defer cancel()
	for {
		outcome, err := write(recordCtx)
		switch {
		case err == nil:
			log.Info("attempt finished", "outcome", outcome)
			return outcome
		case errors.Is(err, store.ErrStaleLease):
			log.Warn("result rejected: lease no longer held")
			return "rejected"
		}
		log.Warn("could not record result, will try again", "error", err)
		select {
		case <-recordCtx.Done():
			log.Error("gave up recording; the job will run again when its lease expires")
			return "not recorded"
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// backoff picks a random wait between zero and an exponentially growing limit.
// The randomness stops jobs that failed together from retrying together.
func (w *Worker) backoff(attempt int32) time.Duration {
	limit := w.cfg.BackoffBase
	for i := int32(1); i < attempt && limit < w.cfg.BackoffMax; i++ {
		limit *= 2
	}
	return rand.N(min(limit, w.cfg.BackoffMax)) + time.Millisecond //nolint:gosec // jitter, not security
}
