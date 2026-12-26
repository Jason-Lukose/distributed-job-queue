// Command check submits jobs to a running system, waits for them to finish,
// and compares what was accepted with what happened.
//
//	check smoke        one job of each type must succeed
//	check load -n 300  every accepted job must reach a final state
//	check slow -n 300  jobs that only take time; each must use one attempt
//	check dead -n 1    jobs that must fail for good
//	check fair -max-running 16  see fair.go
//	check bench -rate 1000 -for 10m  speed at a fixed rate; see bench.go
//
// It makes API keys for its own tenants in PostgreSQL and deletes them at the end.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testserver"
)

type checker struct {
	pb.JobQueueServiceClient
	keys     *keyring
	tenant   string // if set, every spread job belongs to it
	run      string // starts every tenant name, so that runs stay apart
	callback string // base URL of the test server
	over     time.Duration
	refused  *atomic.Int64 // submissions over a tenant's rate
	// outage makes load repeat calls that fail, and count them.
	outage bool
	failed *atomic.Int64
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("PASS")
}

func run() error {
	if len(os.Args) < 2 {
		return errors.New("usage: check smoke | load | slow | dead | fair | bench [flags]")
	}
	flags := flag.NewFlagSet("check", flag.ExitOnError)
	n := flags.Int("n", 300, "jobs to submit")
	wait := flags.Duration("wait", 90*time.Second, "how long to wait for jobs to finish")
	graceful := flags.Bool("graceful", false, "fail if any lease expired")
	crash := flags.Bool("expect-crash", false, "fail unless at least one lease expired")
	outage := flags.Bool("outage", false, "repeat calls that fail, and require that some do")
	over := flags.Duration("over", 0, "spread the submissions over this time")
	each := flags.Duration("each", 10*time.Second, "how long each slow job runs")
	tenant := flags.String("tenant", "", "submit every job for this tenant, to look at them with its key")
	maxRunning := flags.Int("max-running", 48, "running limit of each tenant")
	rate := flags.Int("rate", 1000, "submissions a second")
	length := flags.Duration("for", time.Minute, "how long to keep up the rate")
	analyze := flags.Bool("analyze", true, "refresh the row counts of PostgreSQL before measuring")
	_ = flags.Parse(os.Args[2:])
	ctx, cancel := context.WithTimeout(context.Background(), *wait)
	defer cancel()

	var env app.Env
	secure, err := env.TLSFiles().Client()
	if err != nil {
		return err
	}
	pool, err := app.OpenDB(ctx, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	conn, err := grpc.NewClient(env.String("API_ADDR", "127.0.0.1:50052"),
		grpc.WithTransportCredentials(credentials.NewTLS(secure)),
		// Use every API replica that DNS returns, not just the first.
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	c := checker{
		JobQueueServiceClient: pb.NewJobQueueServiceClient(conn),
		run:                   fmt.Sprintf("check-%d", time.Now().UnixNano()),
		callback:              env.String("CALLBACK_URL", "http://127.0.0.1:8080"),
		tenant:                *tenant,
		over:                  *over,
		refused:               &atomic.Int64{},
		outage:                *outage,
		failed:                &atomic.Int64{},
	}
	c.keys = &keyring{store: store.New(pool), run: c.run, byTenant: map[string]string{}}
	defer c.keys.remove(pool)
	switch os.Args[1] {
	case "smoke":
		return c.smoke(ctx)
	case "load":
		return c.load(ctx, *n, *crash, *graceful)
	case "slow":
		return c.same(ctx, *n, fmt.Sprintf(`{"duration_ms":%d}`, each.Milliseconds()), pb.JobStatus_JOB_STATUS_SUCCEEDED)
	case "dead":
		return c.same(ctx, *n, `{"fail_rate":1,"permanent":true}`, pb.JobStatus_JOB_STATUS_DEAD)
	case "fair":
		return c.fair(ctx, *maxRunning)
	case "bench":
		return c.bench(ctx, pool, *rate, *length, *analyze)
	}
	return fmt.Errorf("unknown check %q", os.Args[1])
}

func (c checker) smoke(ctx context.Context) error {
	for _, j := range []struct{ kind, payload string }{
		{"checksum", `{"seed":1,"size_bytes":1048576}`},
		{"flaky", `{"seed":1,"fail_rate":0}`},
		{"http_callback", fmt.Sprintf(`{"url":"%s/callback?fail_first=1","body":"{}"}`, c.callback)},
	} {
		id, err := c.submit(ctx, job{tenant: c.run, kind: j.kind, payload: j.payload, key: "smoke-" + j.kind})
		if err != nil {
			return fmt.Errorf("submit %s: %w", j.kind, err)
		}
		got, err := c.finish(ctx, id)
		if err != nil {
			return err
		}
		fmt.Printf("%-14s %s after %d attempt(s)\n", j.kind, got.Job.Status, len(got.Attempts))
		if got.Job.Status != pb.JobStatus_JOB_STATUS_SUCCEEDED {
			return fmt.Errorf("%s: %s", j.kind, got.Job.LastError)
		}
	}
	return nil
}

// tenants is how many tenants share the load, so that no limit slows it down.
const tenants = 8

// spread gives job i a tenant and a priority, each evenly.
func (c checker) spread(i int, kind, payload string) job {
	return job{
		tenant: cmp.Or(c.tenant, fmt.Sprintf("%s-%d", c.run, i%tenants)), kind: kind, payload: payload,
		key: fmt.Sprintf("%s-%d", c.run, i), priority: pb.JobPriority(i/3%3 + 1), //nolint:gosec // 1 to 3
	}
}

// same submits identical jobs. Each must end in the wanted state after one
// attempt: a clean shutdown gives the attempt back, so a second one means that
// a worker was killed or lost its lease.
func (c checker) same(ctx context.Context, n int, payload string, want pb.JobStatus) error {
	ids, err := c.submitMany(ctx, n, func(i int) job { return c.spread(i, "flaky", payload) })
	if err != nil {
		return err
	}
	var wrong, wasted, released int
	for _, id := range ids {
		got, err := c.finish(ctx, id)
		if err != nil {
			return err
		}
		if got.Job.Status != want {
			wrong++
		}
		if got.Job.AttemptCount != 1 {
			wasted++
		}
		released += len(got.Attempts) - 1
	}
	fmt.Printf("%d jobs: %d in the wrong state, %d used more than one attempt, %d handed back by a stopping worker\n",
		len(ids), wrong, wasted, released)
	if wrong+wasted > 0 {
		return errors.New("jobs ended wrongly or wasted attempts")
	}
	return nil
}

// load submits a mix of jobs and accounts for every one that was accepted.
func (c checker) load(ctx context.Context, n int, expectCrash, graceful bool) error {
	ids, err := c.submitMany(ctx, n, c.mix)
	if err != nil {
		return err
	}
	fmt.Println("accepted:             ", len(ids))
	if c.outage {
		fmt.Println("calls that failed:    ", c.failed.Load())
	}

	var missing, unfinished, wronglyDead, expired int
	var callbacks []string // IDs of jobs reported as delivered
	final := map[pb.JobStatus]int{}
	for _, id := range ids {
		got, err := c.finish(ctx, id)
		if status.Code(err) == codes.NotFound {
			missing++
			continue
		}
		if err != nil {
			unfinished++
			continue
		}
		final[got.Job.Status]++
		if got.Job.Type == "http_callback" && got.Job.Status == pb.JobStatus_JOB_STATUS_SUCCEEDED {
			callbacks = append(callbacks, id.id)
		}
		// Only flaky jobs can fail here, and only by using every attempt. Any
		// other dead job is one that a crash should not have killed.
		if got.Job.Status == pb.JobStatus_JOB_STATUS_DEAD &&
			(got.Job.Type != "flaky" || got.Job.AttemptCount < got.Job.MaxAttempts) {
			wronglyDead++
		}
		for _, a := range got.Attempts {
			if a.Outcome == "lease_expired" {
				expired++
			}
		}
	}
	accepted, err := c.accepted(ctx)
	if err != nil {
		return err
	}
	var undelivered, repeats int
	for _, id := range callbacks {
		if n := accepted[id]; n == 0 {
			undelivered++
		} else {
			repeats += n - 1
		}
	}
	fmt.Println("succeeded:            ", final[pb.JobStatus_JOB_STATUS_SUCCEEDED])
	fmt.Println("dead:                 ", final[pb.JobStatus_JOB_STATUS_DEAD])
	fmt.Println("wrongly dead:         ", wronglyDead)
	fmt.Println("missing:              ", missing)
	fmt.Println("unfinished:           ", unfinished)
	fmt.Println("leases expired:       ", expired)
	fmt.Printf("callbacks:             %d succeeded, %d never arrived, %d repeated\n",
		len(callbacks), undelivered, repeats)
	switch {
	case missing+unfinished > 0:
		return errors.New("accepted jobs were lost or did not finish")
	case wronglyDead > 0:
		return errors.New("jobs ended dead that should have been retried")
	case undelivered > 0:
		return errors.New("a callback was reported as succeeded but never arrived")
	case c.outage && c.failed.Load() == 0:
		return errors.New("no call failed, so there was no outage and this run proves nothing")
	case graceful && expired > 0:
		return errors.New("a lease expired, so a worker did not stop cleanly")
	case expectCrash && expired == 0:
		return errors.New("no lease expired, so the crash interrupted nothing and this run proves nothing")
	}
	return nil
}

func (c checker) mix(i int) job {
	switch i % 3 {
	case 1:
		return c.spread(i, "checksum", fmt.Sprintf(`{"seed":%d,"size_bytes":33554432}`, i))
	case 2:
		return c.spread(i, "http_callback", fmt.Sprintf(`{"url":"%s/callback","body":"{}"}`, c.callback))
	}
	return c.spread(i, "flaky", fmt.Sprintf(`{"seed":%d,"fail_rate":0.2,"duration_ms":1000}`, i))
}

// submitMany submits next(0) to next(n-1) and returns those that were accepted.
func (c checker) submitMany(ctx context.Context, n int, next func(i int) job) ([]ref, error) {
	var (
		mu    sync.Mutex
		wg    sync.WaitGroup
		ids   []ref
		first error
	)
	limit := make(chan struct{}, 16)
	for i := range n {
		time.Sleep(c.over / time.Duration(n))
		limit <- struct{}{}
		wg.Go(func() {
			defer func() { <-limit }()
			var id ref
			var err error
			if c.outage {
				var tries int
				id, tries, err = c.keepTrying(ctx, next(i))
				c.failed.Add(int64(tries - 1))
			} else {
				id, err = c.submit(ctx, next(i))
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				first = errors.Join(first, err)
				return
			}
			ids = append(ids, id)
		})
	}
	wg.Wait()
	return ids, first
}

// job is a submission, and ref names an accepted one.
type (
	job struct {
		tenant, kind, payload, key string
		priority                   pb.JobPriority
	}
	ref struct{ tenant, id string }
)

// submit waits and tries again when the tenant is over its rate, as a client
// should.
func (c checker) submit(ctx context.Context, j job) (ref, error) {
	for {
		id, err := c.once(ctx, j)
		if status.Code(err) != codes.ResourceExhausted {
			return id, err
		}
		c.refused.Add(1)
		select {
		case <-ctx.Done():
			return ref{}, err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c checker) once(ctx context.Context, j job) (ref, error) {
	ctx, err := c.keys.login(ctx, j.tenant)
	if err != nil {
		return ref{}, err
	}
	r, err := c.SubmitJob(ctx, &pb.SubmitJobRequest{
		TenantId: j.tenant, Type: j.kind, Payload: []byte(j.payload), IdempotencyKey: j.key, Priority: j.priority,
		Timeout: durationpb.New(5 * time.Minute), // slow jobs outlast the default
	})
	return ref{j.tenant, r.GetJob().GetId()}, err
}

// keepTrying repeats a failed submission until ctx ends. An error does not say
// whether the job was stored; the same idempotency key makes a repeat safe.
func (c checker) keepTrying(ctx context.Context, j job) (id ref, tries int, err error) {
	for {
		tries++
		// A connection to a server that vanished may never answer.
		callCtx, cancel := context.WithTimeout(ctx, tryFor)
		id, err = c.once(callCtx, j)
		cancel()
		if err == nil {
			return id, tries, nil
		}
		select {
		case <-ctx.Done():
			return ref{}, tries, err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// finish waits for a job to reach a final state.
func (c checker) finish(ctx context.Context, id ref) (*pb.GetJobResponse, error) {
	ctx, err := c.keys.login(ctx, id.tenant)
	if err != nil {
		return nil, err
	}
	for {
		got, err := c.GetJob(ctx, &pb.GetJobRequest{TenantId: id.tenant, JobId: id.id})
		if err != nil && c.outage && status.Code(err) != codes.NotFound && ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("get job %s: %w", id.id, err)
		}
		switch got.Job.Status {
		case pb.JobStatus_JOB_STATUS_SUCCEEDED, pb.JobStatus_JOB_STATUS_DEAD, pb.JobStatus_JOB_STATUS_CANCELLED:
			return got, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("job %s is still %s", id.id, got.Job.Status)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// accepted asks the test server which callbacks reached it.
func (c checker) accepted(ctx context.Context) (testserver.Accepted, error) {
	var s testserver.Accepted
	// The final count is still wanted if the wait for jobs ran out of time.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.callback+"/accepted", nil)
	if err != nil {
		return s, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return s, err
	}
	defer func() { _ = resp.Body.Close() }()
	return s, json.NewDecoder(resp.Body).Decode(&s)
}
