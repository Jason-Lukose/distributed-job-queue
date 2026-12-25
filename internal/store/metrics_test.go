package store

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// numbers reads a registry the way Prometheus does. A histogram counts as its
// number of observations.
func numbers(t *testing.T, c prometheus.Collector) map[string]float64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			name := f.GetName()
			for _, l := range m.GetLabel() {
				if l.GetName() != "type" {
					name += " " + l.GetValue()
				}
			}
			if f.GetType() == dto.MetricType_HISTOGRAM {
				out[name] = float64(m.GetHistogram().GetSampleCount())
			} else {
				out[name] = m.GetCounter().GetValue()
			}
		}
	}
	return out
}

// Q-26: put jobs through everything that can happen and check each number.
func TestEveryRequiredMetricIsExported(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	s.ReportTypes("checksum")
	if n, ok := numbers(t, s)["jobqueue_jobs_dead_total"]; !ok || n != 0 {
		t.Error("no zero for dead jobs before the first one")
	}
	ctx := context.Background()

	ok := newJob(func(j *NewJob) { j.IdempotencyKey = "k" })
	submit(t, s, ok)
	submit(t, s, ok) // duplicate
	j := claimOne(t, s, "w")
	wantErr(t, s.Complete(ctx, j.ID, j.FencingToken), nil)
	wantErr(t, s.Complete(ctx, j.ID, j.FencingToken), ErrStaleLease) // late

	// One job that fails, is released, loses its lease, and then dies.
	id := submit(t, s, newJob(attempts(2))).ID
	j = claimOne(t, s, "w")
	_, err := s.Fail(ctx, id, j.FencingToken, "busy", false, time.Hour)
	wantErr(t, err, nil)
	makeDue(t, s, id)
	j = claimOne(t, s, "w")
	wantErr(t, s.Release(ctx, id, j.FencingToken), nil)
	claimOne(t, s, "w")
	expireLease(t, s, id)
	_, dead, err := s.Reap(ctx, 10)
	if err != nil || dead != 1 {
		t.Fatalf("dead=%d err=%v", dead, err)
	}

	// The database still knows about the dead job when the worker is gone.
	q, err := New(s.pool).QueueStats(ctx)
	if err != nil || len(q.RecentlyDead) != 1 || q.RecentlyDead["checksum"] != 1 {
		t.Errorf("recently dead = %v, want one checksum job (err %v)", q.RecentlyDead, err)
	}

	got := numbers(t, s)
	want := map[string]float64{
		"jobqueue_jobs_submitted_total accepted":       2,
		"jobqueue_jobs_submitted_total duplicate":      1,
		"jobqueue_attempts_total succeeded":            1,
		"jobqueue_attempts_total retryable_error":      1,
		"jobqueue_attempts_total released":             1,
		"jobqueue_attempts_total lease_expired":        1,
		"jobqueue_jobs_retried_total":                  1, // a release is not a retry
		"jobqueue_jobs_dead_total":                     1,
		"jobqueue_stale_results_total":                 1,
		"jobqueue_job_wait_seconds normal":             4,
		"jobqueue_attempt_run_seconds succeeded":       1,
		"jobqueue_attempt_run_seconds retryable_error": 1,
		"jobqueue_attempt_run_seconds released":        1,
	}
	for name, n := range want {
		if got[name] != n {
			t.Errorf("%s = %v, want %v", name, got[name], n)
		}
	}
	if len(got) != len(want) {
		t.Errorf("exported %v", got)
	}
}
