package scheduler

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	queueJobs = prometheus.NewDesc("jobqueue_jobs",
		"Unfinished jobs: waiting (due), delayed (not due yet), or running. Reported by the lead scheduler.", []string{"state"}, nil)
	oldestWaiting = prometheus.NewDesc("jobqueue_oldest_waiting_seconds",
		"How long the first job in line has been due. Reported by the lead scheduler.", nil, nil)
	recentlyDead = prometheus.NewDesc("jobqueue_recently_dead_jobs",
		"Jobs that died in the last ten minutes and were not replayed. Reported by the lead scheduler.", []string{"type"}, nil)
	outboxRows = prometheus.NewDesc("jobqueue_outbox_rows",
		"Announcements not yet sent to Kafka. Reported by the lead scheduler.", nil, nil)
)

// measure updates the queue metrics. A failure costs only the metrics: they
// disappear, which has its own alert.
func (s *Scheduler) measure(ctx context.Context) {
	err := call(ctx, func(ctx context.Context) error {
		q, err := s.store.QueueStats(ctx)
		if err != nil {
			return err
		}
		s.queue.Store(&q)
		return nil
	})
	if err != nil && ctx.Err() == nil {
		s.log.Warn("cannot measure the queue", "error", err)
		s.queue.Store(nil)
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
	if q == nil {
		return
	}
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	gauge(queueJobs, float64(q.Waiting), "waiting")
	gauge(queueJobs, float64(q.Delayed), "delayed")
	gauge(queueJobs, float64(q.Running), "running")
	gauge(oldestWaiting, q.OldestWaiting.Seconds())
	for jobType, n := range q.RecentlyDead {
		gauge(recentlyDead, float64(n), jobType)
	}
	gauge(outboxRows, float64(q.Outbox))
}
