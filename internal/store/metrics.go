package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
)

// metrics counts state changes where they happen, after they are committed.
// Labels are limited to job type, priority, and outcome: a tenant or job ID
// would create a time series for each value.
type metrics struct {
	submitted *prometheus.CounterVec
	attempts  *prometheus.CounterVec
	retried   *prometheus.CounterVec
	dead      *prometheus.CounterVec
	stale     prometheus.Counter
	wait      *prometheus.HistogramVec
	run       *prometheus.HistogramVec
}

// From 5 ms to about 80 minutes; jobs may run for an hour.
var jobSeconds = prometheus.ExponentialBuckets(0.005, 2.5, 16)

func newMetrics() metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: "jobqueue_" + name, Help: help}, labels)
	}
	histogram := func(name, help string, labels ...string) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "jobqueue_" + name, Help: help, Buckets: jobSeconds}, labels)
	}
	return metrics{
		submitted: counter("jobs_submitted_total", "Submissions. A duplicate returned an existing job; too_fast was refused.", "type", "result"),
		attempts:  counter("attempts_total", "Finished attempts by outcome, including lease_expired.", "type", "outcome"),
		retried:   counter("jobs_retried_total", "Attempts that failed or lost their lease and will be tried again.", "type"),
		dead:      counter("jobs_dead_total", "Jobs that ended dead.", "type"),
		stale: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "jobqueue_stale_results_total", Help: "Results rejected because the worker no longer held the lease.",
		}),
		wait: histogram("job_wait_seconds", "Time from when an attempt was due until a worker claimed it. Leaves out jobs held by a tenant's limit.", "type", "priority"),
		run:  histogram("attempt_run_seconds", "Time from claim to recorded result.", "type", "outcome"),
	}
}

func (m metrics) all() []prometheus.Collector {
	return []prometheus.Collector{m.submitted, m.attempts, m.retried, m.dead, m.stale, m.wait, m.run}
}

var priorityNames = map[int16]string{1: "low", 2: "normal", 3: "high"}

// ReportTypes exports zeros for job types that have not been seen yet.
// Prometheus cannot see a counter rise if it first appears at 1, so without
// this the dashboard would miss the first one.
func (s *Store) ReportTypes(types ...string) {
	for _, t := range types {
		s.metrics.dead.WithLabelValues(t)
		s.metrics.retried.WithLabelValues(t)
	}
}

// Describe implements prometheus.Collector.
func (s *Store) Describe(ch chan<- *prometheus.Desc) {
	for _, c := range s.metrics.all() {
		c.Describe(ch)
	}
}

// Collect implements prometheus.Collector.
func (s *Store) Collect(ch chan<- prometheus.Metric) {
	for _, c := range s.metrics.all() {
		c.Collect(ch)
	}
}

// ended records one finished attempt.
func (m metrics) ended(jobType, outcome string, status Status) {
	m.attempts.WithLabelValues(jobType, outcome).Inc()
	switch {
	case status == StatusDead:
		m.dead.WithLabelValues(jobType).Inc()
	case status == StatusQueued && outcome != "released":
		m.retried.WithLabelValues(jobType).Inc()
	}
}

// QueueStats describes unfinished work at one moment.
type QueueStats struct {
	Waiting int64 // due, not started, and not held
	Held    int64 // due, but the tenant is at its running limit
	Delayed int64 // not due yet, including retries backing off
	Running int64
	Outbox  int64 // announcements not yet sent to Kafka
	// OldestWaiting is how long the first waiting job has been due, or if it was
	// held, how long ago it was woken.
	OldestWaiting time.Duration
	// RecentlyDead counts, by type, the jobs that died in the last ten minutes
	// and have not been replayed.
	RecentlyDead map[string]int64
}

// QueueStats measures the queue.
func (s *Store) QueueStats(ctx context.Context) (QueueStats, error) {
	var q QueueStats
	var oldest float64
	err := s.pool.QueryRow(ctx, `
		SELECT waiting, held, delayed, oldest,
			(SELECT count(*) FROM jobs WHERE status = 'running'),
			(SELECT count(*) FROM outbox)
		FROM (SELECT count(*) FILTER (WHERE run_at <= now() AND NOT held) AS waiting,
				count(*) FILTER (WHERE run_at <= now() AND held) AS held,
				count(*) FILTER (WHERE run_at > now()) AS delayed,
				COALESCE(extract(epoch FROM greatest(now() - min(since) FILTER (WHERE NOT held), interval '0')), 0)::float8 AS oldest
			FROM (SELECT run_at, COALESCE(hold_rank > '-infinity', false) AS held,
					CASE hold_rank WHEN '-infinity' THEN updated_at ELSE run_at END AS since
				FROM jobs WHERE `+nextLook+` <= 'infinity') j) q`).
		Scan(&q.Waiting, &q.Held, &q.Delayed, &oldest, &q.Running, &q.Outbox)
	if err != nil {
		return QueueStats{}, fmt.Errorf("measure queue: %w", err)
	}
	// Read from the table, not a counter in the worker: a worker removed soon
	// after its job died takes the counter with it, and nobody would be told.
	rows, err := s.pool.Query(ctx, `
		SELECT type, count(*) FROM jobs
		WHERE status = 'dead' AND finished_at > now() - interval '10 minutes' GROUP BY type`)
	if err != nil {
		return QueueStats{}, fmt.Errorf("count dead jobs: %w", err)
	}
	q.RecentlyDead = map[string]int64{}
	var jobType string
	var n int64
	if _, err := pgx.ForEachRow(rows, []any{&jobType, &n}, func() error { q.RecentlyDead[jobType] = n; return nil }); err != nil {
		return QueueStats{}, fmt.Errorf("count dead jobs: %w", err)
	}
	q.OldestWaiting = time.Duration(oldest * float64(time.Second))
	return q, nil
}
