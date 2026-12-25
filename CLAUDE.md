# Distributed Job Queue

## Purpose

For applications that need slow or unreliable work (sending webhooks, processing files) to finish even when servers crash.
It accepts background jobs over gRPC, runs them across many workers, and does not lose an accepted job when a machine fails.

## Current status

Milestone: between 3 and 4: priorities (Q-16) and tenant limits (Q-17), built on 2026-12-25; waiting for Jason's approval to merge PR 6
Done: Milestones 1 and 2, merged 2026-12-24; Milestone 3, merged 2026-12-25. Acceptance checks passed from fresh clones
Next: merge once approved, then plan Milestone 4 (load tests). The design quiz for everything so far is still owed
Known issues:
- How long jobs are held by a tenant's limit is not measured (ADR 14)
- If one priority's topic cannot be written, the publisher stops for all three (ADR 13)
- Jobs can wait behind a busy worker while another is idle (ADR 8), and removing a worker can restart a long job

## Commands

- Setup: `make setup` installs pinned tools into `./bin` (development only; needs Go 1.27)
- Run: `make up`, then `make smoke` (needs only Docker)
- Test: `make test` (needs Docker; always runs with `-race`)
- Lint: `make lint`
- Everything CI runs: `make verify`; it must pass before every commit
- Failure check: `make failure-check` (five kinds of failure, three runs each; about eight minutes)
- Fairness check: `make fairness-check` (priorities and tenant limits; about a minute)
- Kubernetes: `make k8s-up`, `make k8s-smoke`, `make k8s-open` (dashboard and traces), `make k8s-down`
- Kubernetes checks: `make k8s-scale-check`, `make k8s-alert-check`, `make k8s-upgrade-check` (two to five minutes each; one at a time)
- After editing `.proto` files: `make generate`
- Benchmark: Milestone 4
- Tear down: `make down` (also deletes local data)

## Architecture

```text
Client -> gRPC API -> PostgreSQL (job + outbox row, one transaction)
                          |
                    Outbox publisher -> Kafka -> Workers -> Job handlers
                          ^                         |
          Scheduler and reaper <---- PostgreSQL <---+ (claims, heartbeats, results)
```

PostgreSQL is the source of truth. Kafka only delivers work. If they disagree, PostgreSQL wins.

The scheduler includes the reaper. Two run; one leads.

Where things live:

- `proto/jobqueue/v1/`: API definition; generated code in `gen/`
- `cmd/`: one folder per binary: `api`, `publisher`, `scheduler`, `worker`, `migrate` (schema and Kafka topic), `testserver`, and `check` (smoke and invariant checker)
- `internal/store`: every state transition and nearly all SQL (the leader lock is in `internal/scheduler`); `lease.go` holds what workers do, `dispatch.go` the outbox, `tenant.go` limits and held jobs
- `internal/api`: gRPC handlers, validation, error codes, health
- `internal/worker`: claim loop, heartbeats, shutdown
- `internal/queue`: all Kafka code; `internal/publisher`: outbox to Kafka; `internal/scheduler`: leader election, reaping, due jobs
- `internal/handlers`: `checksum`, `http_callback`, `flaky`
- `internal/testdb`, `internal/testkafka`: a fresh database or topic for each test
- `internal/ops`: `/metrics` and `/healthz`; `internal/tracing`: spans; metrics are defined in `internal/store/metrics.go` and `internal/scheduler/metrics.go`
- `deploy/chart/jobqueue`: Helm chart, dashboard, and alerts; `deploy/local`: local PostgreSQL, Kafka, and add-on settings; `deploy/monitoring`: alert tests
- `migrations/`, `compose.yaml`, `Dockerfile`, `scripts/failure-check.sh`, `scripts/k8s.sh`, `scripts/k8s-check.sh`
- `docs/adr/`, `docs/ACCEPTANCE.md`, `docs/results/`

## Rules that must never break

1. The API returns success only after the job is committed to PostgreSQL.
2. Every accepted job eventually reaches `succeeded`, `dead`, or `cancelled`.
3. A worker that has lost its lease cannot record a result.
4. Delivery is **at least once**. Never claim "exactly once." Handlers are made safe to repeat using idempotency keys.

## Conventions

- **State changes:** only `internal/store` changes job state. Each transition is one guarded SQL statement or transaction (`lockThenQuery` when it depends on a lease or attempt row) that checks the current status; a worker's transition also checks the fencing token and an unexpired lease.
- **Time:** leases and due times use the PostgreSQL clock, never a worker's clock.
- **Errors:** wrap with `%w`; handlers mark an error permanent or temporary; unknown errors are temporary. gRPC codes are mapped in one place.
- **Logs:** structured `slog`, with job ID and fencing token. Never log payloads, idempotency keys, or credentials.
- **Migrations:** must work with the previous version still running; set `lock_timeout`, and build indexes `CONCURRENTLY` in a migration of their own.
- **Metrics and traces:** label by job type, priority, and outcome only, never tenant or job ID. No error text in spans; it may quote a payload.
- **Tests:** store and concurrency tests run against real PostgreSQL, not mocks. Wait on conditions, not fixed sleeps.
- **Data:** synthetic only. No secrets in Git, logs, screenshots, or videos.
- **Commits:** small, imperative subject, with the requirement ID where one applies (`Q-03: reject reused key with new payload`). Do not commit code Jason cannot explain.
- **Milestones:** one at a time. At the end: run the acceptance checks, show real output, quiz Jason on the design, update this file.
- **Privacy:** this repository is public. `PROJECT_REQUIREMENTS.md` stays local and must never be committed.
- **Paths:** the local folder name contains spaces; quote paths in scripts and the Makefile.

## Decisions

1. [PostgreSQL is the source of truth](docs/adr/0001-postgresql-is-the-source-of-truth.md)
2. [Leases and fencing tokens](docs/adr/0002-leases-and-fencing-tokens.md)
3. [At-least-once delivery](docs/adr/0003-at-least-once-delivery.md)
4. [Idempotent submission](docs/adr/0004-idempotent-submission.md)
5. [Attempts, crashes, and replay](docs/adr/0005-attempts-and-replay.md): a clean shutdown refunds the attempt, a crash does not
6. [Cancellation takes effect at once](docs/adr/0006-cancellation.md)
7. [Transactional outbox](docs/adr/0007-transactional-outbox.md)
8. [Kafka consumer groups](docs/adr/0008-kafka-consumer-groups.md)
9. [Scheduler leadership](docs/adr/0009-scheduler-leadership.md)
10. [Autoscaling signal](docs/adr/0010-autoscaling-signal.md): waiting plus running jobs
11. [Tracing through the outbox](docs/adr/0011-tracing-through-the-outbox.md)
12. [Health checks](docs/adr/0012-health-checks.md): no restart because PostgreSQL or Kafka is down
13. [Priorities share the workers](docs/adr/0013-priorities.md): 6 to 3 to 1, one Kafka topic each
14. [Tenant limits](docs/adr/0014-tenant-limits.md): jobs over the limit are held in PostgreSQL

## Measured results

Never write an estimate here. No performance figures yet.

| Metric | Value | Date | Raw output |
|---|---|---|---|
| Accepted jobs lost when the only worker is killed (3 runs of 300 jobs) | 0 | 2026-12-24 | [output](docs/results/2026-12-24-m1-crash-check.md) |
| Accepted jobs lost across 15 failure checks: workers, Kafka, Kafka's data, lead scheduler, publisher (6,300 jobs) | 0 | 2026-12-24 | [output](docs/results/2026-12-24-m2-failure-check.md) |
| Accepted jobs lost while every pod was replaced and a node drained (3,000 jobs, one run) | 0 | 2026-12-25 | [output](docs/results/2026-12-25-m3-kubernetes.md) |
| Accepted jobs lost when the 15 failure checks were repeated after Milestone 3 (6,300 jobs) | 0 | 2026-12-25 | [output](docs/results/2026-12-25-m3-kubernetes.md) |
| Accepted jobs lost when the 15 failure checks were repeated with priorities and tenant limits (6,300 jobs) | 0 | 2026-12-25 | [output](docs/results/2026-12-25-priorities-and-limits.md) |
