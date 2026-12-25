package store

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// metrics counts state changes where they happen, after they are committed.
// Labels are limited to job type and outcome: a tenant or job ID would create
// a time series for each value.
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
		submitted: counter("jobs_submitted_total", "Accepted submissions. A duplicate returned an existing job.", "type", "result"),
		attempts:  counter("attempts_total", "Finished attempts by outcome, including lease_expired.", "type", "outcome"),
		retried:   counter("jobs_retried_total", "Attempts that failed or lost their lease and will be tried again.", "type"),
		dead:      counter("jobs_dead_total", "Jobs that ended dead.", "type"),
		stale: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "jobqueue_stale_results_total", Help: "Results rejected because the worker no longer held the lease.",
		}),
		wait: histogram("job_wait_seconds", "Time from when an attempt was due until a worker claimed it.", "type"),
		run:  histogram("attempt_run_seconds", "Time from claim to recorded result.", "type", "outcome"),
	}
}

func (m metrics) all() []prometheus.Collector {
	return []prometheus.Collector{m.submitted, m.attempts, m.retried, m.dead, m.stale, m.wait, m.run}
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
	Waiting int64 // due, not started
	Delayed int64 // not due yet, including retries backing off
	Running int64
	Outbox  int64 // announcements not yet sent to Kafka
	// OldestWaiting is how long the first job in line has been due.
	OldestWaiting time.Duration
}

// QueueStats measures the queue.
func (s *Store) QueueStats(ctx context.Context) (QueueStats, error) {
	var q QueueStats
	var oldest float64
	err := s.pool.QueryRow(ctx, `
		SELECT waiting, delayed, oldest,
			(SELECT count(*) FROM jobs WHERE status = 'running'),
			(SELECT count(*) FROM outbox)
		FROM (SELECT count(*) FILTER (WHERE run_at <= now()) AS waiting,
				count(*) FILTER (WHERE run_at > now()) AS delayed,
				COALESCE(extract(epoch FROM greatest(now() - min(run_at), interval '0')), 0)::float8 AS oldest
			FROM jobs WHERE status = 'queued') q`).
		Scan(&q.Waiting, &q.Delayed, &oldest, &q.Running, &q.Outbox)
	if err != nil {
		return QueueStats{}, fmt.Errorf("measure queue: %w", err)
	}
	q.OldestWaiting = time.Duration(oldest * float64(time.Second))
	return q, nil
}
