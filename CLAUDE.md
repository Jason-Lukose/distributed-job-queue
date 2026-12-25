# Distributed Job Queue

## Purpose

For applications that need slow or unreliable work (sending webhooks, processing files) to finish even when servers crash.
It accepts background jobs over gRPC, runs them across many workers, and does not lose an accepted job when a machine fails.

## Current status

Milestone: 3 (Kubernetes), planning
Done: Milestones 1 and 2, merged 2026-12-24; acceptance checks passed from fresh clones
Next: approval of `PLAN.md`, then task 3.1. The design quiz for Milestones 1 and 2 is still owed
Known issues:
- Stale results are counted in memory only until metrics arrive (Q-26)
- Priority is stored but does not affect order yet (Q-16); it and tenant limits (Q-17) come after Milestone 3
- For Milestone 3: Kafka lag will not include running jobs, because offsets are committed at claim time; and a failed offset commit is not retried, so lag can stay too high

## Commands

- Setup: `make setup` installs pinned tools into `./bin` (development only; needs Go 1.27)
- Run: `make up`, then `make smoke` (needs only Docker)
- Test: `make test` (needs Docker; always runs with `-race`)
- Lint: `make lint`
- Everything CI runs: `make verify`; it must pass before every commit
- Failure check: `make failure-check` (five kinds of failure, three runs each; about eight minutes)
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
- `internal/store`: every state transition and nearly all SQL (the leader lock is in `internal/scheduler`); `lease.go` holds what workers do, `dispatch.go` the outbox
- `internal/api`: gRPC handlers, validation, error codes, health
- `internal/worker`: claim loop, heartbeats, shutdown
- `internal/queue`: all Kafka code; `internal/publisher`: outbox to Kafka; `internal/scheduler`: leader election, reaping, due jobs
- `internal/handlers`: `checksum`, `http_callback`, `flaky`
- `internal/testdb`, `internal/testkafka`: a fresh database or topic for each test
- `migrations/`, `compose.yaml`, `Dockerfile`, `scripts/failure-check.sh`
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

## Measured results

Never write an estimate here. No performance figures yet.

| Metric | Value | Date | Raw output |
|---|---|---|---|
| Accepted jobs lost when the only worker is killed (3 runs of 300 jobs) | 0 | 2026-12-24 | [output](docs/results/2026-12-24-m1-crash-check.md) |
| Accepted jobs lost across 15 failure checks: workers, Kafka, Kafka's data, lead scheduler, publisher (6,300 jobs) | 0 | 2026-12-24 | [output](docs/results/2026-12-24-m2-failure-check.md) |
