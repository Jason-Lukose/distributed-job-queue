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

	"github.com/Jason-Lukose/distributed-job-queue/internal/handlers"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

const reapBatch = 500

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
	// Poll is how long to wait before looking for work again when idle.
	Poll         time.Duration
	ReapInterval time.Duration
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
	case c.Poll <= 0 || c.ReapInterval <= 0 || c.BackoffBase <= 0 || c.BackoffMax < c.BackoffBase:
		return errors.New("poll, reap, and backoff times must be positive, and maximum backoff at least the base")
	}
	return nil
}

// Worker runs jobs until told to stop.
type Worker struct {
	cfg      Config
	store    *store.Store
	handlers map[string]handlers.Func
	log      *slog.Logger
	// abandon closes when running jobs must be given back.
	abandon chan struct{}
}

// New returns a Worker. The config must already be valid.
func New(cfg Config, s *store.Store, h map[string]handlers.Func, log *slog.Logger) *Worker {
	return &Worker{cfg: cfg, store: s, handlers: h, log: log.With("worker", cfg.ID), abandon: make(chan struct{})}
}

// Run works until ctx ends, then stops claiming, lets running jobs finish
// within ShutdownGrace, and releases the rest. Call it once.
func (w *Worker) Run(ctx context.Context) {
	var background, jobs sync.WaitGroup
	background.Go(func() { w.reapLoop(ctx) })

	slots := make(chan struct{}, w.cfg.Concurrency) // holds one entry per running job
	freed := make(chan struct{}, 1)
	for ctx.Err() == nil {
		// Claim only what can start now. A claimed job waiting for a slot
		// would hold a lease while doing nothing.
		free := w.cfg.Concurrency - len(slots)
		// PostgreSQL starts the lease after this moment, so measuring from here
		// never makes the worker believe it has longer than it does.
		leaseEnds := time.Now().Add(w.cfg.Lease)
		claimed := w.claim(ctx, free)
		for _, job := range claimed {
			slots <- struct{}{}
			jobs.Go(func() {
				w.execute(job, leaseEnds)
				<-slots
				select {
				case freed <- struct{}{}:
				default:
				}
			})
		}
		if free > 0 && len(claimed) == free {
			continue // there may be more work; the next pass waits if full
		}
		select {
		case <-ctx.Done():
		case <-freed:
		case <-time.After(w.cfg.Poll):
		}
	}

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
	background.Wait()
}

func (w *Worker) claim(ctx context.Context, limit int) []store.Job {
	if limit == 0 {
		return nil
	}
	// Giving up on a claim is costly: PostgreSQL may have committed it, leaving
	// the job leased with nobody running it. So shutdown does not interrupt a
	// claim, and the reply is useful until much of the lease has passed.
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.Lease/2)
	defer cancel()
	jobs, err := w.store.Claim(claimCtx, w.cfg.ID, w.cfg.Lease, limit)
	if err != nil {
		w.log.Error("claim failed", "error", err)
	}
	return jobs
}

func (w *Worker) reapLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(w.cfg.ReapInterval):
		}
		requeued, dead, err := w.store.Reap(ctx, reapBatch)
		switch {
		case err != nil && ctx.Err() == nil:
			w.log.Error("reap failed", "error", err)
		case requeued+dead > 0:
			w.log.Warn("expired leases reaped", "requeued", requeued, "dead", dead)
		}
	}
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

	result := make(chan error, 1)
	go func() { result <- w.call(ctx, job) }()

	beat := time.NewTicker(w.cfg.Heartbeat)
	defer beat.Stop()
	abandon, stopping := w.abandon, ctx.Done()
	var giveUp <-chan time.Time
	for {
		select {
		case err := <-result:
			w.record(ctx, job, err, leaseEnds, log)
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
			w.record(ctx, job, context.Cause(ctx), leaseEnds, log)
			<-result //nolint:errcheck // too late to record; this only holds the slot
			return
		}
	}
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
// could still be valid.
func (w *Worker) record(ctx context.Context, job store.Job, result error, leaseEnds time.Time, log *slog.Logger) {
	cause := context.Cause(ctx)
	if errors.Is(cause, errLost) {
		log.Warn("stopped: lease lost or job cancelled")
		return
	}
	backoff := w.backoff(job.AttemptCount)
	write := func(ctx context.Context) (string, error) {
		switch {
		case result == nil:
			return "succeeded", w.store.Complete(ctx, job.ID, job.FencingToken)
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
			return
		case errors.Is(err, store.ErrStaleLease):
			log.Warn("result rejected: lease no longer held")
			return
		}
		log.Warn("could not record result, will try again", "error", err)
		select {
		case <-recordCtx.Done():
			log.Error("gave up recording; the job will run again when its lease expires")
			return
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
