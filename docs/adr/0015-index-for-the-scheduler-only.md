# 15. An index that only the scheduler can use

**Status:** accepted, 2026-12-25

## Context
The scheduler needs to find queued jobs that are due, so there was an index of all queued jobs. PostgreSQL may use any index that fits a query, and it chooses by estimated cost. If it last counted rows while the queue was empty, that index looked free. It then used it to submit or claim a single job, which read every queued job.

The [load tests](../results/2026-12-25-m4-load.md) showed the effect. Once a backlog formed, each submission got slower, which made the backlog grow. At 6,000 submissions a second the system accepted fewer than 600.

## Options
1. Refresh the row counts more often.
2. Rewrite each query so that PostgreSQL cannot match the index.
3. Change the index so that only the scheduler's queries match it.

## Decision
Option 3. The index is on the expression `CASE WHEN status = 'queued' THEN dispatch_at END`. PostgreSQL uses such an index only for a query that contains the same expression. Two of ours do: finding due jobs and measuring the queue. Both are meant to look through it.

Option 1 only makes the problem rarer: a queue can go from empty to full in seconds. Option 2 has to be remembered in every new query.

`store: TestBacklogDoesNotSlowEachJob` counts the rows that each step reads while 5,000 jobs wait. `TestFinishedJobsDoNotSlowMetrics` does the same for the metrics with 20,000 finished jobs. An independent review saw an earlier wording of that query, `IS NOT NULL`, read a whole table of 600,000 jobs. We could not repeat that on a simpler table, so no test covers the wording. The current one is estimated at a third of the cost.

## Downside accepted
- The expression looks odd, and must be the same in the migration and the code.
- This removes the worst case, not every bad plan. Until PostgreSQL counts the rows again, normally within about a minute, two others remain:
  - Finding due jobs also looks in the outbox. If that was counted while empty and then fills up, as when Kafka fails, one search can take seconds. Delayed jobs and retries then start late.
  - On a new, empty database, the first backlog can be planned badly.
- During an upgrade, the old scheduler has no index until it is replaced, and reads the whole table on each tick. The same is true after going back to the previous version.
