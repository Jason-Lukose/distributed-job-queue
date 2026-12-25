# 2. Leases and fencing tokens

**Status:** accepted, 2026-12-24

## Context
A worker can crash, or pause and wake up later believing it still owns its job. The system cannot tell a dead worker from a slow one.

## Options
1. Hold a database lock or transaction open while the job runs.
2. A time-limited lease only.
3. A lease plus a fencing token that rises on every claim.

## Decision
Option 3. The lease lets someone else take over after a crash. The token stops the old worker from recording a result afterwards. Every change a worker makes requires status `running`, the current token, **and** an unexpired lease. The token never resets, even on replay. Expiry is judged only by PostgreSQL's clock, and only after the job's row is locked: a statement that waits for a lock does not re-check the time by itself.

Option 1 ties up a connection per job and dies with the connection. Option 2 lets a paused worker overwrite its successor's result.

## Downside accepted
Recovery waits for the lease to expire (30 s by default). Work finished just after expiry is rejected and repeated. The token protects the queue's own records, not outside systems: a stale worker can still send a webhook.
