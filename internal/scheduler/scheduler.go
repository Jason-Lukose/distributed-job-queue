// Package scheduler requeues jobs whose lease expired and announces the jobs
// that are due. Any number of replicas may run; one leads and the rest wait to
// take over.
//
// The leader is whoever holds a PostgreSQL session advisory lock on a
// connection of its own, so no other system is needed and PostgreSQL frees the
// lock when that connection ends. A leader can lose its connection just after
// checking it, so two may briefly work at once. That is safe: every store
// operation here is a guarded transaction that skips rows locked by another.
// Leadership only avoids wasted work; correctness does not depend on it.
package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

// LockKey is the advisory lock that means "I am the scheduler leader". The
// value is "jobsched" in ASCII. Nothing else using this database may take it.
const LockKey int64 = 0x6a6f627363686564

const (
	// batch limits how long one transaction holds row locks.
	batch = 500
	// callTimeout stops an unresponsive database from hanging the loop.
	callTimeout = 5 * time.Second
)

// Config sets the scheduler's pace.
type Config struct {
	Tick  time.Duration // how often the leader works
	Elect time.Duration // how often a follower tries to become leader
}

// Validate rejects settings that would make a loop spin.
func (c Config) Validate() error {
	if c.Tick <= 0 || c.Elect <= 0 {
		return errors.New("tick and election intervals must be positive")
	}
	return nil
}

// Scheduler is one replica.
type Scheduler struct {
	cfg   Config
	pool  *pgxpool.Pool
	store *store.Store
	log   *slog.Logger
	// silence is how long the lock's connection may be quiet before PostgreSQL
	// ends it. Without this, a leader whose machine froze or lost its network
	// would keep the lock until TCP gave up, which can take hours.
	silence time.Duration
}

// New returns a Scheduler. The config must already be valid.
func New(cfg Config, pool *pgxpool.Pool, s *store.Store, log *slog.Logger) *Scheduler {
	return &Scheduler{
		cfg: cfg, pool: pool, store: s, log: log,
		// A healthy leader pings at least once per tick plus one call.
		silence: cfg.Tick + 3*callTimeout,
	}
}

// Run leads whenever it can, until ctx ends. Database failures never end it.
func (s *Scheduler) Run(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := s.elect(ctx)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			s.log.Warn("cannot run for leader", "error", err)
		case conn == nil:
			s.log.Debug("another scheduler leads")
		default:
			s.log.Info("became leader")
			err := s.lead(ctx, conn)
			if ctx.Err() == nil {
				s.log.Warn("lost leadership", "error", err)
			} else {
				s.log.Info("resigned leadership")
			}
		}
		if conn != nil {
			s.disconnect(ctx, conn) // releases the lock
		}
		// Waiting after a lost leadership too keeps a broken database from
		// causing a hot loop.
		select {
		case <-ctx.Done():
		case <-time.After(s.cfg.Elect):
		}
	}
}

// elect returns a connection holding the lock, or nil if another session has
// it. The connection is made outside the pool: the lock belongs to the session,
// so a connection returned to the pool would keep it while others used it.
func (s *Scheduler) elect(ctx context.Context) (*pgx.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	cfg := s.pool.Config().ConnConfig // a copy
	cfg.RuntimeParams["idle_session_timeout"] = strconv.FormatInt(s.silence.Milliseconds(), 10)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	var won bool
	err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, LockKey).Scan(&won)
	if err != nil || !won {
		s.disconnect(ctx, conn)
		return nil, err
	}
	return conn, nil
}

// disconnect still says goodbye to the server when ctx has ended, so that a
// follower can take over at once.
func (s *Scheduler) disconnect(ctx context.Context, conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
	defer cancel()
	if err := conn.Close(ctx); err != nil {
		s.log.Debug("closing lock connection", "error", err)
	}
}

// lead works once per tick. It returns when ctx ends or the lock's connection
// can no longer be shown to be alive.
func (s *Scheduler) lead(ctx context.Context, conn *pgx.Conn) error {
	tick := time.NewTicker(s.cfg.Tick)
	defer tick.Stop()
	for {
		if err := s.drain(ctx, conn, "reap expired leases", s.reap); err != nil {
			return err
		}
		if err := s.drain(ctx, conn, "dispatch due jobs", s.dispatch); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// drain runs step until it returns less than a full batch, proving leadership
// before each one. It returns an error only if that proof fails; a failed step
// is tried again next tick.
func (s *Scheduler) drain(ctx context.Context, conn *pgx.Conn, name string, step func(context.Context) (int, error)) error {
	for {
		// A live session still holds its locks.
		if err := call(ctx, conn.Ping); err != nil {
			return err
		}
		var n int
		err := call(ctx, func(ctx context.Context) (err error) {
			n, err = step(ctx)
			return err
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error(name+" failed", "error", err)
			}
			return nil
		}
		if n < batch {
			return nil
		}
	}
}

func call(ctx context.Context, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	return f(ctx)
}

func (s *Scheduler) reap(ctx context.Context) (int, error) {
	requeued, dead, err := s.store.Reap(ctx, batch)
	if requeued+dead > 0 {
		s.log.Info("reaped expired leases", "requeued", requeued, "dead", dead)
	}
	return requeued + dead, err
}

func (s *Scheduler) dispatch(ctx context.Context) (int, error) {
	n, err := s.store.DispatchDue(ctx, batch)
	if n > 0 {
		s.log.Info("announced due jobs", "count", n)
	}
	return n, err
}
