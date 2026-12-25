package handlers

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

type flakyPayload struct {
	Seed       uint64  `json:"seed"`
	FailRate   float64 `json:"fail_rate"` // 0 never fails, 1 always fails
	Permanent  bool    `json:"permanent"` // failures are not retried
	DurationMS int64   `json:"duration_ms"`
}

// Flaky fails at a chosen rate, for testing retries. Whether an attempt fails
// depends only on the seed, job ID, and fencing token, so a run can be
// reproduced while each retry still gets a new chance.
func Flaky(ctx context.Context, job store.Job) error {
	var p flakyPayload
	if err := decode(job.Payload, &p); err != nil {
		return err
	}
	if !(p.FailRate >= 0 && p.FailRate <= 1) || p.DurationMS < 0 {
		return Permanent(errors.New("fail_rate must be between 0 and 1, and duration_ms not negative"))
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(p.DurationMS) * time.Millisecond):
	}
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%s/%d", job.ID, job.FencingToken)
	if rand.New(rand.NewPCG(p.Seed, h.Sum64())).Float64() >= p.FailRate { //nolint:gosec // simulation, not security
		return nil
	}
	err := errors.New("simulated failure")
	if p.Permanent {
		return Permanent(err)
	}
	return err
}
