# Distributed Job Queue

## Purpose

For applications that need slow or unreliable work (sending webhooks, processing files) to finish even when servers crash.
It accepts background jobs over gRPC, runs them across many workers, and does not lose an accepted job when a machine fails.

## Current status

Milestone: 1 (correct on one machine), in progress
Done: requirements reviewed, tool versions checked, `PLAN.md` approved
Next: tasks 1.1 to 1.14
Known issues: none recorded

## Commands

None of these exist yet. Each is created by the `PLAN.md` task shown; remove the task number once it works.

- Setup: `make setup` (1.1), only needed for development outside Docker
- Run: `make up` (1.12), needs only Docker
- Test: `make test` (1.1), always with `-race`
- Lint: `make lint` (1.1)
- Everything CI runs: `make verify` (1.2)
- Benchmark: Milestone 4
- Tear down: `make down` (1.12)

## Architecture

Target design. Milestone 1 builds only the API, PostgreSQL, and one worker that polls PostgreSQL directly.

```text
Client -> gRPC API -> PostgreSQL (job + outbox row, one transaction)
                          |
                    Outbox publisher -> Kafka -> Workers -> Job handlers
                          ^                         |
          Scheduler and reaper <---- PostgreSQL <---+ (claims, heartbeats, results)
```

PostgreSQL is the source of truth. Kafka only delivers work. If they disagree, PostgreSQL wins.

Planned layout:

- `proto/jobqueue/v1/`: API definition; generated code in `gen/`
- `cmd/api`, `cmd/worker`: one binary per service (`cmd/publisher`, `cmd/scheduler` arrive in Milestone 2)
- `internal/store`: every SQL statement and state transition
- `internal/api`: gRPC handlers and validation
- `internal/worker`: claim loop, heartbeats, shutdown
- `internal/handlers`: `checksum`, `http_callback`, `flaky`
- `migrations/`: SQL migrations
- `docs/adr/`, `docs/ACCEPTANCE.md`, `docs/results/`

## Rules that must never break

1. The API returns success only after the job is committed to PostgreSQL.
2. Every accepted job eventually reaches `succeeded`, `dead`, or `cancelled`.
3. A worker that has lost its lease cannot record a result.
4. Delivery is **at least once**. Never claim "exactly once." Handlers are made safe to repeat using idempotency keys.

## Conventions

- **State changes:** only `internal/store` changes job state. Each transition is one guarded SQL statement or transaction that checks the current status; a worker's transition also checks the fencing token and an unexpired lease.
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

Agreed on 2026-12-24. ADRs are written in the task that implements each one.

- Cancelling a running job takes effect at once; the worker's later result is rejected.
- Every claim uses up an attempt, including one lost to a crash. A clean shutdown gives the attempt back.
- `RetryJob` replays a dead job under the same ID with a fresh attempt budget; error history is kept.

The other approved design choices are in `PLAN.md`.

## Measured results

None yet. Never write an estimate here.

| Metric | Value | Date | Raw output |
|---|---|---|---|
