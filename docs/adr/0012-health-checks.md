# 12. Health checks do not fail when PostgreSQL or Kafka is down

**Status:** accepted, 2026-12-24

## Context
Kubernetes restarts a container whose liveness probe fails, and stops sending calls to a pod whose readiness probe fails. A probe that checks the wrong thing turns a short outage into a long one.

## Options
1. Liveness checks PostgreSQL and Kafka.
2. Liveness checks only that the process answers.
3. Liveness checks that the service's own work loop is still going round.

## Decision
| Service | Liveness | Readiness |
|---|---|---|
| API | gRPC health answers | PostgreSQL answers |
| Publisher, scheduler | The main loop went round recently, even if its work failed | Same |
| Worker | The process answers | Same |

Option 1 would restart every pod during a PostgreSQL outage. That fixes nothing, and all of them would reconnect at once when it returns. Option 3 catches a hung loop, which a restart does fix.

A worker is judged only by its process. It already limits each step: jobs have timeouts, and a job whose lease is lost is stopped. A full worker that waits an hour for its jobs is healthy.

## Downside accepted
A worker with a hung claim loop would not be restarted. Its jobs would be requeued by the scheduler or go to other workers, and the alert on the oldest waiting job would fire.
