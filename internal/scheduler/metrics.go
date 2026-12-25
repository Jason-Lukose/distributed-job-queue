package scheduler

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

var (
	queueJobs = prometheus.NewDesc("jobqueue_jobs",
		"Unfinished jobs: waiting (due), held (their tenant is at its running limit), delayed (not due yet), or running. Reported by the lead scheduler.", []string{"state"}, nil)
	oldestWaiting = prometheus.NewDesc("jobqueue_oldest_waiting_seconds",
		"How long the first waiting job has been due. Leaves out held jobs. Reported by the lead scheduler.", nil, nil)
	recentlyDead = prometheus.NewDesc("jobqueue_recently_dead_jobs",
		"Jobs that died in the last ten minutes and were not replayed. Reported by the lead scheduler.", []string{"type"}, nil)
	outboxRows = prometheus.NewDesc("jobqueue_outbox_rows",
		"Announcements not yet sent to Kafka. Reported by the lead scheduler.", nil, nil)
)

type measurement struct {
	store.QueueStats
	at time.Time
}

// measure keeps the queue metrics up to date until ctx ends, when the next
// leader takes over. A failure costs only the metrics: they disappear after a
// while, which has its own alert.
func (s *Scheduler) measure(ctx context.Context) {
	defer s.queue.Store(nil)
	tick := time.NewTicker(measureEvery)
	defer tick.Stop()
	for {
		callCtx, cancel := context.WithTimeout(ctx, measureTimeout)
		q, err := s.store.QueueStats(callCtx)
		cancel()
		if err == nil {
			s.queue.Store(&measurement{q, time.Now()})
		} else if ctx.Err() == nil {
			s.log.Warn("cannot measure the queue", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Describe implements prometheus.Collector.
func (s *Scheduler) Describe(ch chan<- *prometheus.Desc) {
	ch <- queueJobs
	ch <- oldestWaiting
	ch <- recentlyDead
	ch <- outboxRows
}

// Collect implements prometheus.Collector. Followers report nothing, so every
// number has one source.
func (s *Scheduler) Collect(ch chan<- prometheus.Metric) {
	q := s.queue.Load()
	if q == nil || time.Since(q.at) > maxAge {
		return
	}
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	gauge(queueJobs, float64(q.Waiting), "waiting")
	gauge(queueJobs, float64(q.Held), "held")
	gauge(queueJobs, float64(q.Delayed), "delayed")
	gauge(queueJobs, float64(q.Running), "running")
	gauge(oldestWaiting, q.OldestWaiting.Seconds())
	for jobType, n := range q.RecentlyDead {
		gauge(recentlyDead, float64(n), jobType)
	}
	gauge(outboxRows, float64(q.Outbox))
}
