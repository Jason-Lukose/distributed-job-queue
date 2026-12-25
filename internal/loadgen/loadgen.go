// Package loadgen makes calls on a fixed schedule and measures how long each
// one took.
package loadgen

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Sample describes one call.
type Sample struct {
	Due  time.Duration // since the start of the run
	Late time.Duration // how long after Due the generator made the call
	// Took is measured from Due, not from when the call was made. If anything is
	// slow, callers in real life wait for all of that time.
	Took  time.Duration
	Tries int
	Err   error
}

// Run makes rate calls a second for the given time and waits for them to end.
// It never waits for one call before making the next: a generator that does so
// sends less when the server is slow, and hides the problem.
//
// call gets the number of the call and returns how often it had to try.
func Run(ctx context.Context, rate int, length time.Duration, call func(ctx context.Context, i int) (tries int, err error)) []Sample {
	samples := make([]Sample, int(length.Seconds()*float64(rate)))
	start := time.Now()
	var calls sync.WaitGroup
	for i := range samples {
		s := &samples[i]
		s.Due = time.Duration(float64(i) / float64(rate) * float64(time.Second))
		time.Sleep(time.Until(start.Add(s.Due)))
		calls.Go(func() {
			s.Late = time.Since(start) - s.Due
			s.Tries, s.Err = call(ctx, i)
			s.Took = time.Since(start) - s.Due
		})
	}
	calls.Wait()
	return samples
}

// Percentile returns the smallest value that at least p percent of the samples
// do not exceed.
func Percentile(samples []Sample, p float64, value func(Sample) time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	v := make([]time.Duration, len(samples))
	for i, s := range samples {
		v[i] = value(s)
	}
	slices.Sort(v)
	// Rounded up, so that p99 of 10 samples is the largest and not the ninth.
	n := int(float64(len(v))*p/100 + 0.999999)
	return v[min(max(n, 1), len(v))-1]
}

// Took selects a value for Percentile, as do the functions below.
func Took(s Sample) time.Duration { return s.Took }

// Served selects the time since the call was really made.
func Served(s Sample) time.Duration { return s.Took - s.Late }

// Late selects how late the generator itself was.
func Late(s Sample) time.Duration { return s.Late }
