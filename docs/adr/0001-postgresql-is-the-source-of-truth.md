# 1. PostgreSQL is the source of truth

**Status:** accepted, 2026-12-24

## Context
A client that is told "accepted" must be able to rely on it. The system will also use Kafka from Milestone 2, so two stores could disagree about a job.

## Options
1. Kafka holds jobs; a database holds a copy for queries.
2. PostgreSQL holds jobs; anything else only signals that work is available.
3. Redis or another in-memory store, with persistence turned on.

## Decision
Option 2. `SubmitJob` returns only after the row is committed. Every state change is one guarded statement or transaction in `internal/store`, so it applies completely or not at all. In Milestone 1 the worker polls PostgreSQL with `FOR UPDATE SKIP LOCKED`.

## Downside accepted
Every submission, claim, heartbeat, and result costs a database write, so PostgreSQL is the likely first bottleneck, and nothing works while it is down. Milestone 4 will measure this.
