# 9. One scheduler leads, chosen by an advisory lock

**Status:** accepted, 2026-12-24

## Context
Something must announce delayed jobs and retries when due, and requeue jobs whose worker died. If only one process can do it, its crash stops both.

## Options
1. One scheduler, restarted when it fails.
2. Several schedulers, all working.
3. Several schedulers, with a leader chosen by a PostgreSQL advisory lock.
4. A leader chosen through etcd, ZooKeeper, or a Kubernetes Lease.

## Decision
Option 3. The leader holds the lock on a connection of its own and checks that connection before every batch. When the connection ends, PostgreSQL frees the lock and a follower takes over within about 2 s. PostgreSQL also ends a leader's session after about 15 s of silence, which covers a frozen process or a lost network. A leader whose work fails gives up the lock, so one that is connected but broken cannot block the others.

Correctness does not depend on having one leader. Every action is a guarded transaction that skips rows locked by another, so two leaders overlapping for a moment is safe. Leadership only avoids wasted work. That makes option 2 workable too, but its replicas would compete for the same rows on every tick.

Option 4 adds a system, or ties the design to Kubernetes, to solve a problem PostgreSQL already solves here.

## Downside accepted
Leadership depends on PostgreSQL, but so does all of the scheduler's work. Each follower opens a connection every 2 s to try for the lock.
