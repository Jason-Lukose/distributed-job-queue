# 14. Tenant limits are enforced in PostgreSQL

**Status:** accepted, 2026-12-25

## Context
One tenant must not be able to take every worker or flood the API. Workers and API copies are separate processes, so none can count alone.

## Options
For running jobs:
1. Each worker limits what it runs for a tenant.
2. A stored counter for each tenant.
3. Count the tenant's running jobs at every claim, one claim at a time for each tenant.

For a job over the limit:
1. Leave it in Kafka.
2. Hold it in PostgreSQL and announce it again later.

## Decision
**Running limit:** option 3. The count needs a lock, or two workers could both take the last free place. A stored counter could be wrong after a crash; a count of rows cannot.

**Over the limit:** option 2. The job stays `queued` and uses no attempt, and other tenants' jobs move on. When one of the tenant's jobs ends, the same transaction announces the next held one. The scheduler finds the rest on every tick, such as after a cancellation, a crash, or a raised limit.

**Order of held jobs:** by due time, with normal treated as one minute later and low as five. A low job waits longer, but newer jobs cannot pass it for ever.

**Promised places:** an announced job is promised a place, so that no more are announced than can run. After 5 seconds the promise no longer holds back more urgent jobs. Otherwise a tenant's low jobs, stuck behind other tenants' low jobs, could block its own high ones.

**Submission rate:** each tenant has a number of tokens in PostgreSQL, shared by all API copies. Each submission uses one, and they refill at the tenant's rate, up to two seconds' worth. Without one, the call fails with `RESOURCE_EXHAUSTED` and nothing is stored. A repeat of an accepted job still returns the original.

**Defaults:** 48 running jobs and 100 submissions a second. The `tenants` table can override them for one tenant.

## Downside accepted
- Every submission writes one more small row, and one tenant's submissions take turns on it. Milestone 4 will measure the cost.
- After a PostgreSQL crash, a tenant may get back the tokens of its last moments. That write does not wait for the disk; storing a job always does.
- Limits are changed with SQL. An API for them must wait for login (Q-30), because without it a caller could raise its own.
- The `tenants` table keeps a row for every tenant name ever used.
- During an upgrade, old workers do not enforce the running limit.
- How long jobs are held is not measured, only how many. The "waiting too long" alert leaves them out, because a tenant at its limit is not an outage.
