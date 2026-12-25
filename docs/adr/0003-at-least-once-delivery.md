# 3. At-least-once delivery

**Status:** accepted, 2026-12-24

## Context
A worker can crash after a job's effect happens but before recording it. On restart, nothing in PostgreSQL shows whether the effect happened.

## Options
1. At most once: record first, then act. A crash loses the work.
2. At least once: act first, then record. A crash repeats the work.
3. Claim "exactly once."

## Decision
Option 2. Option 3 is not possible for effects outside our database, because no transaction covers both the effect and the record. Handlers must be safe to repeat. `http_callback` sends the job ID as `Idempotency-Key`, the same on every attempt, so the receiver can ignore repeats.

## Downside accepted
Receivers have to deduplicate. One that ignores the key can see an effect twice.
