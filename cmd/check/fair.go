package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
)

// prompt is how soon a job of a quiet tenant must start while another tenant
// floods the queue. It takes about 0.1 s; the margin is for slow machines.
const prompt = time.Second

// fair checks tenant limits and priorities. The system must have four workers
// with eight slots each, and be otherwise idle.
func (c checker) fair(ctx context.Context, maxRunning int) error {
	// Workers that have just started need some seconds to join their consumer
	// groups. That is not what this check measures.
	warm, err := c.submitMany(ctx, 96, func(i int) job {
		j := c.spread(i, "flaky", `{}`)
		j.key = "warm-" + j.key
		return j
	})
	if err == nil {
		_, err = c.runs(ctx, warm)
	}
	if err != nil {
		return fmt.Errorf("warm up: %w", err)
	}
	c.refused.Store(0)
	return errors.Join(c.flood(ctx, maxRunning), c.priorities(ctx))
}

// flood lets one tenant submit as fast as it can while another submits a job
// now and then.
func (c checker) flood(ctx context.Context, maxRunning int) error {
	var greedy []ref
	var floodErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		greedy, floodErr = c.submitMany(ctx, 500, func(i int) job {
			j := c.spread(i, "flaky", `{"duration_ms":500}`)
			j.tenant = c.run + "-greedy"
			return j
		})
	})
	var quiet []ref
	for i := range 20 {
		time.Sleep(300 * time.Millisecond)
		id, err := c.submit(ctx, job{tenant: c.run + "-quiet", kind: "flaky", payload: `{}`, key: fmt.Sprint(i)})
		if err != nil {
			return err
		}
		quiet = append(quiet, id)
	}
	wg.Wait()
	if floodErr != nil {
		return floodErr
	}
	floodRuns, err := c.runs(ctx, greedy)
	if err != nil {
		return err
	}
	quietRuns, err := c.runs(ctx, quiet)
	if err != nil {
		return err
	}
	most, slowest := overlap(floodRuns), slices.MaxFunc(quietRuns, func(a, b attempt) int { return int(a.wait() - b.wait()) }).wait()
	fmt.Printf("flood:      %d jobs, %d submissions refused, at most %d running (limit %d)\n", len(floodRuns), c.refused.Load(), most, maxRunning)
	var waits []time.Duration
	for _, r := range quietRuns {
		waits = append(waits, r.wait().Round(time.Millisecond))
	}
	fmt.Printf("quiet:      %d jobs started after %v\n", len(quietRuns), waits)
	switch {
	case c.refused.Load() == 0:
		return errors.New("no submission was refused, so the rate limit was not tested")
	case most > maxRunning:
		return errors.New("a tenant ran more jobs than its limit")
	case most < maxRunning:
		return errors.New("the flood never reached its limit, so this run proves nothing")
	case slowest > prompt:
		return errors.New("a flood by one tenant delayed another")
	}
	return nil
}

// priorities submits low jobs behind a large backlog of high ones.
func (c checker) priorities(ctx context.Context) error {
	const high, low = 400, 10
	ids, err := c.submitMany(ctx, high+low, func(i int) job {
		j := c.spread(i, "flaky", `{"duration_ms":1000}`)
		j.key, j.priority = "p-"+j.key, pb.JobPriority_JOB_PRIORITY_HIGH
		if i >= high {
			j.priority = pb.JobPriority_JOB_PRIORITY_LOW
		}
		return j
	})
	if err != nil {
		return err
	}
	runs, err := c.runs(ctx, ids)
	if err != nil {
		return err
	}
	var highs, lows []attempt
	for _, r := range runs {
		if r.priority == pb.JobPriority_JOB_PRIORITY_LOW {
			lows = append(lows, r)
		} else {
			highs = append(highs, r)
		}
	}
	byStart := func(a, b attempt) int { return a.started.Compare(b.started) }
	lastLow, lastHigh := slices.MaxFunc(lows, byStart).started, slices.MaxFunc(highs, byStart).started
	// High jobs that started while a low one was waiting.
	passed := 0
	for _, r := range highs {
		if r.started.After(lows[0].due) && r.started.Before(lastLow) {
			passed++
		}
	}
	fmt.Printf("priorities: the last of %d low jobs started %s before the last of %d high ones, after %d high jobs had passed it\n",
		low, lastHigh.Sub(lastLow).Round(time.Millisecond), high, passed)
	switch {
	case !lastLow.Before(lastHigh):
		return errors.New("low jobs waited for every high one, so they were starved")
	case passed < 3*low:
		return errors.New("high jobs were not preferred")
	case passed > high/2: // about 60 with shares of 6 to 1
		return errors.New("low jobs got less than their share")
	}
	return nil
}

// attempt is one run of a job, in PostgreSQL's time.
type attempt struct {
	priority               pb.JobPriority
	due, started, finished time.Time
}

func (r attempt) wait() time.Duration { return r.started.Sub(r.due) }

// runs waits for the jobs to succeed and returns every attempt.
func (c checker) runs(ctx context.Context, ids []ref) ([]attempt, error) {
	var out []attempt
	for _, id := range ids {
		got, err := c.finish(ctx, id)
		if err != nil {
			return nil, err
		}
		if got.Job.Status != pb.JobStatus_JOB_STATUS_SUCCEEDED {
			return nil, fmt.Errorf("job %s ended %s", id.id, got.Job.Status)
		}
		for _, a := range got.Attempts {
			out = append(out, attempt{got.Job.Priority, got.Job.RunAt.AsTime(), a.StartedAt.AsTime(), a.FinishedAt.AsTime()})
		}
	}
	return out, nil
}

// overlap returns the most runs that were in progress at any one time.
func overlap(runs []attempt) int {
	most := 0
	for _, r := range runs {
		n := 0
		for _, o := range runs {
			if !o.started.After(r.started) && o.finished.After(r.started) {
				n++
			}
		}
		most = max(most, n)
	}
	return most
}
