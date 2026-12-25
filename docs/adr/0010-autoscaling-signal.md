# 10. Workers scale on waiting plus running jobs

**Status:** accepted, 2026-12-24

## Context
The number of workers should follow the amount of work. The usual signal is Kafka lag: messages sent but not yet committed. Here a worker commits a message when it claims the job (ADR 8), so lag falls to zero while every worker is still busy.

## Options
1. CPU use.
2. Kafka lag alone.
3. Kafka lag plus the number of running jobs in PostgreSQL.
4. A metric from the lead scheduler, read through Prometheus.

## Decision
Option 3, using KEDA. The target is one worker for every eight jobs, which is how many a worker runs at once. The number of workers rises at once and falls slowly, because removing a worker moves its Kafka partitions to others.

Option 1 misses jobs that wait on a network. Option 2 would remove workers in the middle of their jobs. Those jobs would be handed back and run again, so nothing would be lost, but work would be repeated. Option 4 would make scaling depend on the monitoring system.

If either number cannot be read, Kubernetes keeps the current number of workers. This was [tested](../results/2026-12-25-m3-kubernetes.md) for PostgreSQL, not for Kafka.

**Update, 2026-12-25:** Kafka lag is now the sum over the three priority topics (ADR 13). Jobs held by a tenant's limit do not count, because more workers would not start them (ADR 14).

## Downside accepted
Kubernetes does not know which workers are busy. When the number falls, it may remove one in the middle of a job. The job keeps its attempt but starts again.

KEDA needs a login to the jobs database. It has its own, which can read one column, `status`, and nothing else. Twelve workers is the limit, because the Kafka topic has twelve partitions and each belongs to one worker.
