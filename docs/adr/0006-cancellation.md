# 6. Cancellation takes effect at once

**Status:** accepted, 2026-12-24

## Context
An operator may cancel a job that a worker is running.

## Options
1. Refuse; allow only queued jobs to be cancelled.
2. Record a request, and mark the job cancelled when the worker confirms.
3. Mark it cancelled now, and let the worker find out.

## Decision
Option 3. Cancelling removes the lease, so the worker's result is rejected, and its next heartbeat fails and stops the handler. If a completion and a cancellation race, the database lets exactly one win. Option 2 would leave the caller waiting on a worker that may be dead.

## Downside accepted
The handler keeps running until its next heartbeat (up to 10 s by default). A `cancelled` job may therefore have had effects, and these are not undone.
