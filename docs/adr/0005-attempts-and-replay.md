# 5. Attempts, crashes, and replay

**Status:** accepted, 2026-12-24

## Context
Every accepted job must reach a final state, including one that crashes each worker that touches it.

## Options
1. Count only errors reported by handlers.
2. Count every claim.
3. Count every claim, but refund one released by a clean shutdown.

## Decision
Option 3. Counting claims bounds a job that kills workers; option 1 would loop forever. The refund stops routine deployments from using up a healthy long job's budget. Permanent errors go straight to `dead`. Temporary ones wait a random time up to a limit that doubles from 1 s to 5 min.

`RetryJob` replays a dead job under the same ID with a fresh budget, keeping its history. The fencing token is not reset, because a worker from before the replay must stay locked out.

## Downside accepted
Several unlucky machine crashes can send a healthy job to `dead`, and an operator must replay it. `dead` is final only until then.

A claim can also be wasted without a crash. If PostgreSQL saves a claim but the reply is lost, the worker does not know it owns the job, so the lease runs out and the attempt counts. A job allowed only one attempt then ends `dead` without having run; it can be replayed.
