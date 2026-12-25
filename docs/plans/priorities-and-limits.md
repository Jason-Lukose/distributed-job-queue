# Plan: priorities and tenant limits

**Status:** approved 2026-12-25 with both recommendations; merged the same day. [Results](../results/2026-12-25-priorities-and-limits.md).

**Goal:** urgent jobs start sooner without starving the rest, and no tenant can take over the system.

**Covers:** Q-16 and Q-17. They come before load testing because they change how jobs are submitted and claimed. Finished plans: [Milestone 1](milestone-1.md), [Milestone 2](milestone-2.md), [Milestone 3](milestone-3.md).

**Not included:** load targets (Milestone 4), and an API for changing limits. That waits for login (Q-30); without it, any caller could raise their own limit.

## How it will work

```text
SubmitJob -> rate limit -> job + outbox row -> publisher -> jobs.ready.high
             (too fast:                                  -> jobs.ready       (normal)
              refused)                                   -> jobs.ready.low
                                                                |
   worker with a free slot picks a topic by share, then claims the job
                                                                |
             tenant below its running limit?  yes -> run
                                              no  -> held in PostgreSQL until
                                                     one of its jobs ends
```

## Design choices to approve

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Priority order | One Kafka topic for each priority. When all three have jobs waiting, slots go 6 to high, 3 to normal, 1 to low. An empty topic's turn passes to the others | Low always gets a share, so it cannot starve. High is favoured, not guaranteed to go first. A running job is never interrupted, so a high job still waits for a free slot. |
| Rate limit | Limits each tenant's `SubmitJob` calls per second, with room for a short burst. Over it, the call fails with `RESOURCE_EXHAUSTED` | Refused before anything is accepted, so rule 2 holds. The count is kept in PostgreSQL so that all API copies share it. That adds a small write to every submission; Milestone 4 will measure its cost. |
| Repeated submissions | A repeat of an accepted job still returns the original, even over the limit | Q-03 requires it. A repeat does use up some of the rate. |
| Running limit | Limits each tenant's running jobs. It is checked at the claim, under a lock for that tenant | Without the lock, two workers could each see one free place and both take it. Claims for one tenant then happen one at a time. |
| Counting running jobs | Count the rows each time, using an index | A stored counter could drift after a crash. A crashed worker's jobs count until they are reaped. |
| Jobs over the running limit | The job stays `queued`, uses no attempt, and is marked as held. Its Kafka message is dropped, so other tenants' jobs behind it move on | Leaving it in Kafka would block its partition. |
| Restarting held jobs | When a job finishes, the same transaction announces the tenant's next held job. The scheduler also looks on every tick, for cancelled and reaped jobs, raised limits, and anything missed | The scheduler alone would add up to half a second to every job of a busy tenant. |
| Order of held jobs | By due time, with normal treated as 1 minute later and low as 5 minutes later | A low job waits longer, but newer jobs cannot pass it forever. |
| Settings | Defaults for everyone in the Helm chart, with exceptions for single tenants in a `tenants` table, changed with SQL | Simple, but needs database access. |
| Autoscaling | Add the lag of all three topics to the running jobs. Held jobs do not count | More workers cannot help a tenant that is at its limit. |
| Metrics | Add a `priority` label to waiting time. Count held jobs and refused submissions in total, never by tenant. Leave held jobs out of the "waiting too long" alert | Three priorities are safe as a label; tenants are not. A tenant at its limit is normal, not an outage. This needs a small change to the metrics rule in `CLAUDE.md`. |

**Upgrades.** Today's topic becomes the normal one, so old and new versions can run together. Until the upgrade ends, old workers ignore the two new topics and do not enforce the running limit.

## Decisions for Jason

1. **Default limits.** I recommend turning them on for every tenant: 48 running jobs, which is half of what 12 workers can run, and 100 submissions a second with bursts of 200. The other choice is no limit unless one is set for a tenant. That surprises nobody, but protects nothing until someone acts.
2. **Priority shares.** I recommend 6, 3, and 1. A steeper split, such as 16, 4, and 1, speeds up high jobs but makes low ones wait much longer.

## Tasks

Each task is finished only when its proof passes. Test names are what will be created.

| # | Task | Covers | Proof |
|---|---|---|---|
| 1 | Three topics, chosen by priority; workers pick by share | Q-16 | `queue: TestSharesHoldUnderBacklog` counts what is received with all topics full; `queue: TestEmptyTopicGivesUpItsTurn`; `queue: TestLowIsNotStarved` keeps high full throughout |
| 2 | Table for tenant limits, columns, and indexes | Q-17 | `store: TestMigrationsUpDownUp` and `TestMigrationYieldsToTraffic`; the previous version's queries still work on the new schema |
| 3 | Running limit at the claim, and holding jobs | Q-17 | `store: TestRunningLimitHoldsUnderConcurrency`: 20 claimers with `-race` never exceed it; `store: TestHeldJobKeepsAttemptAndDoesNotBlockOthers` |
| 4 | Restarting held jobs | Q-17, rule 2 | `store: TestEveryEndingFreesAPlace` (success, failure, release, cancel, reap); `scheduler: TestMissedHeldJobIsFound`; `store: TestHeldLowJobIsNotStarved` |
| 5 | Rate limit in the API | Q-17, Q-03 | `store: TestSubmitRate`, `TestSubmitRateIsShared`; `api: TestRateLimitOverTheWire` |
| 6 | Autoscaling, metrics, dashboard, and alerts | Q-25, Q-26, Q-28 | `make k8s-lint`, `make alerts`; `make k8s-scale-check` with jobs in all three topics |
| 7 | Checker: spread jobs over priorities and tenants, and add a fairness check | Q-16, Q-17 | `make fairness-check`: one tenant floods the queue while another submits a few jobs. The flood never exceeds its limit, the other tenant's jobs start promptly, and low jobs finish while high ones keep arriving |
| 8 | ADRs for priorities and tenant limits; update the README, `docs/ACCEPTANCE.md`, and `CLAUDE.md` | G-01, G-04 | Both requirements map to a passing check |

**Order:** 1 stands alone. 2 to 5 follow in order. 6 to 8 come last. As before, each safeguard is broken on purpose to confirm that a test notices, and an independent agent reviews the result.

No new tools or services are needed.

## Risks

- **Speed:** both limits add work in PostgreSQL to every job, and Milestone 4 aims for 1,000 submissions a second. If the rate limit proves too slow, each API copy can reserve its share in batches, at the cost of a less exact limit.
- **Lost held jobs:** holding a job is a new way to strand one. That is why the scheduler looks for them itself, and why the failure checks are repeated with limits on.
- **Existing checks:** they use one tenant, which the default limits would slow down. Task 7 spreads them over several, so their results stay comparable.
- **More Kafka connections:** a worker may need one consumer for each topic. Task 1 starts by confirming the simplest way to pick between topics.

## End of this step

1. Run `make verify`, `make fairness-check`, `make failure-check`, and every `k8s` check from a fresh clone, and show the real output.
2. Quiz Jason on these choices, plus the 15 questions still owed.
3. Update `CLAUDE.md`, then stop for approval of Milestone 4.
