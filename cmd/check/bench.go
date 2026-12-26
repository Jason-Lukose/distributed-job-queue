package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/loadgen"
)

// perTenant is how many jobs a second each tenant sends, half of what the
// default limit allows.
const perTenant = 50

// tryFor is how long a submission is repeated before it counts as failed.
const tryFor = 10 * time.Second

// bench submits small jobs at a fixed rate, waits for the backlog to clear, and
// looks up every accepted ID in PostgreSQL. It reads the database directly:
// asking the API for hundreds of thousands of jobs would take too long.
func (c checker) bench(ctx context.Context, pool *pgxpool.Pool, rate int, length time.Duration, analyze bool) error {
	// Workers need some seconds to join their consumer groups, and connections
	// are opened as they are needed. Neither is what this measures.
	warm := c
	warm.run += "-warm"
	if _, err := warm.steady(ctx, pool, min(rate, 200), 10*time.Second); err != nil {
		return fmt.Errorf("warm up: %w", err)
	}
	// PostgreSQL plans badly until it has counted a new table's rows, which it
	// first does after a minute or so. A database that has been in use has them.
	if analyze {
		if _, err := pool.Exec(ctx, `ANALYZE`); err != nil {
			return fmt.Errorf("analyze: %w", err)
		}
	}
	fmt.Println("row counts refreshed after the warm-up:", analyze)

	r, err := c.steady(ctx, pool, rate, length)
	if err != nil {
		return err
	}
	r.print(rate, length)
	// Shown even when the wait ran out of time, which is when it matters most.
	late, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	return errors.Join(r.verdict(), r.timeline(late, pool))
}

type benchResult struct {
	samples  []loadgen.Sample
	tenants  []string
	started  time.Time // PostgreSQL's clock
	accepted []string
	drained  time.Duration // from the last submission until no job was left

	missing, unfinished, dead, unclaimed, shared int
	waitP50, waitP99                             float64
}

func (c checker) steady(ctx context.Context, pool *pgxpool.Pool, rate int, length time.Duration) (*benchResult, error) {
	r := &benchResult{}
	for i := range max(1, rate/perTenant) {
		r.tenants = append(r.tenants, c.run+"-"+strconv.Itoa(i))
	}
	// Made now, so that making them is not measured.
	for _, tenant := range r.tenants {
		if _, err := c.keys.login(ctx, tenant); err != nil {
			return nil, err
		}
	}
	if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&r.started); err != nil {
		return nil, err
	}
	ids := make([]string, int(length.Seconds()*float64(rate)))
	r.samples = loadgen.Run(ctx, rate, length, func(ctx context.Context, i int) (int, error) {
		ctx, cancel := context.WithTimeout(ctx, tryFor)
		defer cancel()
		id, tries, err := c.keepTrying(ctx, job{
			tenant: r.tenants[i%len(r.tenants)], key: strconv.Itoa(i), priority: pb.JobPriority(i%3 + 1), //nolint:gosec // 1 to 3
			kind: "checksum", payload: fmt.Sprintf(`{"seed":%d,"size_bytes":4096}`, i),
		})
		ids[i] = id.id
		return tries, err
	})
	for _, id := range ids {
		if id != "" {
			r.accepted = append(r.accepted, id)
		}
	}
	ended := time.Now()
	for {
		var left bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE (CASE WHEN status = 'queued' THEN dispatch_at END) <= 'infinity')
			OR EXISTS (SELECT 1 FROM jobs WHERE status = 'running')`).Scan(&left)
		if err != nil || !left {
			r.drained = time.Since(ended)
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	// The wait may have run out of time; the count is wanted all the more then.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	err := pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE j.id IS NULL),
			count(*) FILTER (WHERE j.status IN ('queued', 'running')),
			count(*) FILTER (WHERE j.status NOT IN ('queued', 'running', 'succeeded')),
			(SELECT count(*) FROM jobs WHERE tenant_id = ANY($2)) - count(DISTINCT j.id),
			count(*) - count(DISTINCT a.id)
		FROM unnest($1::uuid[]) a (id) LEFT JOIN jobs j USING (id)`, r.accepted, r.tenants).
		Scan(&r.missing, &r.unfinished, &r.dead, &r.unclaimed, &r.shared)
	if err == nil {
		err = pool.QueryRow(ctx, `
			SELECT COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY w), 0), COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY w), 0)
			FROM (SELECT extract(epoch FROM min(a.started_at) - min(j.created_at))::float8 AS w
				FROM jobs j JOIN job_attempts a ON a.job_id = j.id WHERE tenant_id = ANY($1) GROUP BY j.id)`, r.tenants).
			Scan(&r.waitP50, &r.waitP99)
	}
	if err != nil {
		return nil, fmt.Errorf("compare with PostgreSQL: %w", err)
	}
	return r, nil
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func (r *benchResult) print(rate int, length time.Duration) {
	retried, failed := 0, 0
	for _, s := range r.samples {
		if s.Tries > 1 {
			retried++
		}
		if s.Err != nil {
			failed++
		}
	}
	took := length
	for _, s := range r.samples {
		took = max(took, s.Due+s.Took)
	}
	fmt.Printf("planned:        %d a second for %s\n", rate, length)
	fmt.Printf("accepted:       %d of %d (%.1f a second)\n", len(r.accepted), len(r.samples),
		float64(len(r.accepted))/took.Seconds())
	fmt.Printf("not accepted:   %d; %d more needed a second try\n", failed, retried-min(retried, failed))
	fmt.Printf("latency ms:     p50 %.1f, p95 %.1f, p99 %.1f, max %.1f\n",
		ms(loadgen.Percentile(r.samples, 50, loadgen.Took)), ms(loadgen.Percentile(r.samples, 95, loadgen.Took)),
		ms(loadgen.Percentile(r.samples, 99, loadgen.Took)), ms(loadgen.Percentile(r.samples, 100, loadgen.Took)))
	fmt.Printf("  without the generator's own delay: p50 %.1f, p99 %.1f\n",
		ms(loadgen.Percentile(r.samples, 50, loadgen.Served)), ms(loadgen.Percentile(r.samples, 99, loadgen.Served)))
	fmt.Printf("generator late: p99 %.1f ms, max %.1f ms\n",
		ms(loadgen.Percentile(r.samples, 99, loadgen.Late)), ms(loadgen.Percentile(r.samples, 100, loadgen.Late)))
	fmt.Printf("time to start:  p50 %.3f s, p99 %.3f s after acceptance\n", r.waitP50, r.waitP99)
	fmt.Printf("backlog clear:  %.1f s after the last submission\n", r.drained.Seconds())
	fmt.Printf("lost:           %d missing, %d unfinished, %d dead\n", r.missing, r.unfinished, r.dead)
	fmt.Printf("stored without a reply reaching the client: %d\n", r.unclaimed)
}

// verdict judges safety, not speed: a slow run is still a valid result.
func (r *benchResult) verdict() error {
	switch {
	case len(r.accepted) == 0:
		return errors.New("nothing was accepted")
	case r.missing+r.unfinished > 0:
		return errors.New("accepted jobs were lost or did not finish")
	case r.shared > 0:
		return fmt.Errorf("%d submissions were given the ID of another job", r.shared)
	case r.dead > 0:
		return errors.New("jobs that cannot fail ended dead")
	}
	return nil
}

// timeline shows whether the system kept up. It is worked out afterwards from
// the stored times, so watching does not slow the run down.
func (r *benchResult) timeline(ctx context.Context, pool *pgxpool.Pool) error {
	step := max(10*time.Second, r.samples[len(r.samples)-1].Due.Round(time.Second)/10)
	rows, err := pool.Query(ctx, `
		SELECT n, accepted, finished, sum(accepted - finished) OVER (ORDER BY n) AS backlog FROM (
			SELECT n, count(*) FILTER (WHERE new) AS accepted, count(*) FILTER (WHERE NOT new) AS finished FROM (
				SELECT floor(extract(epoch FROM created_at - $2) / $3)::int AS n, true AS new FROM jobs WHERE tenant_id = ANY($1)
				UNION ALL
				SELECT floor(extract(epoch FROM finished_at - $2) / $3)::int, false FROM jobs
				WHERE tenant_id = ANY($1) AND finished_at IS NOT NULL)
			GROUP BY n)
		ORDER BY n`, r.tenants, r.started, step.Seconds())
	if err != nil {
		return err
	}
	fmt.Println("\n   from   accepted/s   finished/s   backlog at end   p99 ms")
	var n, accepted, finished, backlog int
	_, err = pgx.ForEachRow(rows, []any{&n, &accepted, &finished, &backlog}, func() error {
		var part []loadgen.Sample
		for _, s := range r.samples {
			if int(s.Due/step) == n {
				part = append(part, s)
			}
		}
		fmt.Printf("%6.0fs %12.0f %12.0f %16d %8.1f\n", (time.Duration(n) * step).Seconds(),
			float64(accepted)/step.Seconds(), float64(finished)/step.Seconds(), backlog,
			ms(loadgen.Percentile(part, 99, loadgen.Took)))
		return nil
	})
	return err
}
