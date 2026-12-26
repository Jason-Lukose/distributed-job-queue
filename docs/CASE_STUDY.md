# Case study: a job queue that keeps accepted jobs

## The problem

Applications often have slow or unreliable work to do, such as sending webhooks or processing files. Servers crash in the middle of it. Once the service has said "accepted", the job must not disappear.

## What was built

A service in Go that accepts jobs over gRPC and runs them on many workers.

```mermaid
flowchart LR
    C[Client] --> A[API]
    A -->|job + outbox row| P[(PostgreSQL)]
    P --> B[Publisher] --> K[Kafka] --> W[Workers]
    W -->|claim, result| P
    S[Scheduler] -->|retries, expired leases| P
```

## Hard decisions, and their price

- **[PostgreSQL holds the truth](adr/0001-postgresql-is-the-source-of-truth.md); Kafka only delivers.** The job and a note to announce it are [saved in one transaction](adr/0007-transactional-outbox.md). *Given up:* every state change costs a database write, and nothing works while PostgreSQL is down.
- **[Leases with fencing tokens](adr/0002-leases-and-fencing-tokens.md).** A worker that stops renewing its lease loses the job, and its late result is refused. *Given up:* recovery waits for the lease to expire, and the token cannot stop an old worker from sending a webhook.
- **[At-least-once delivery](adr/0003-at-least-once-delivery.md).** A job may run more than once. *Given up:* receivers must ignore repeats, or they can see an effect twice.
- **[An API key for each caller](adr/0016-api-keys.md), and [TLS](adr/0017-tls.md) wherever jobs travel.** A key works for one tenant only. *Given up:* the API remembers a key for 30 seconds, so a revoked key works that much longer.

## Measured results

Speed was measured on a laptop with a simulated slow disk. A real server will differ.

| Question | Result |
|---|---|
| 1,000 submissions a second for 10 minutes? | All accepted in three runs; median p99 latency [13.8 ms](results/2026-12-25-m5-login-and-tls.md#speed) |
| Jobs lost in failure tests? | [None in 28 runs](results/2026-12-25-m5-login-and-tls.md#failure-tests): 60,300 accepted, 60,294 succeeded, 6 ended dead after using all their attempts |

## One bottleneck, found and fixed

**Symptom.** Once jobs started to wait, each submission got slower, so more jobs waited.

**Diagnosis.** Query plans and row counts showed that with 5,000 jobs waiting, handling one job [read 60,031 rows](results/2026-12-25-m4-load.md#the-first-bottleneck-and-one-fix). PostgreSQL had counted rows while the queue was empty. It then chose an index of all queued jobs to look up a single job.

**Fix.** An [index that only the scheduler's queries can use](adr/0015-index-for-the-scheduler-only.md). A test now fails if the problem returns.

**[Before and after](results/2026-12-25-m4-load.md#the-first-bottleneck-and-one-fix):**

| Load | Before | After |
|---|---|---|
| 2,000 a second for 40 s, p99 (one run) | 7,119 ms | 28 ms |
| 4,000 a second for 60 s, jobs accepted of 240,000 (median of three) | 23,548 | 86,878 |

The fix moved the limit. It did not remove it.

## What is still weak

- Workers finish [about 1,200 to 1,600 small jobs a second](results/2026-12-25-m4-load.md#what-limits-it-now). Above that, a backlog grows.
- Too many submissions [collapse throughput](results/2026-12-25-m4-load.md#what-limits-it-now). The API has 20 database connections and does not refuse calls early.
- There is one Kafka broker and one PostgreSQL server. [Losing PostgreSQL's disk would lose jobs](results/2026-12-25-m4-failures.md#limits-of-these-tests).
- A job can [wait behind a busy worker](adr/0008-kafka-consumer-groups.md) while another is idle.

## What I would do next

1. **Refuse calls early when the API is full,** so that too much load is turned away instead of slowing everyone. The 4,000 a second test already shows the problem, so it would also show whether this works.
2. **Share each wait for the disk among more jobs,** by recording several claims or results in one transaction. Those waits, and claims for one tenant waiting for each other, are [what limits workers now](results/2026-12-25-m4-load.md#what-limits-it-now).
3. **Run a standby PostgreSQL server,** and test failing over to it under load. Until then, one disk holds every accepted job.
