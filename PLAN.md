# Plan: Milestone 2, distributed

**Status:** waiting for approval. No Milestone 2 code has been written.

**Goal:** jobs reach many workers through Kafka, and no accepted job is lost when a worker, the publisher, the scheduler, or Kafka itself stops.

**Covers:** Q-05, Q-11, Q-15, and Q-06 to Q-14 again with several workers. The finished [Milestone 1 plan](docs/plans/milestone-1.md) also holds the tool versions.

**Not in this milestone:** Kubernetes, autoscaling, metrics, and tracing (Milestone 3); sustained load and the formal failure tests F-1 to F-6 (Milestone 4). Small versions of F-1, F-2, and F-5 run here, so design mistakes show up early.

## How it will work

```text
SubmitJob -> PostgreSQL: job + outbox row, one transaction
                  |
             Publisher: outbox row -> Kafka, then delete the row
                  |
             Workers: read job ID -> claim in PostgreSQL -> commit offset -> run

Scheduler (one active): requeue expired leases; write an outbox row for every job that is due
```

A Kafka message is only a hint: "this job may be ready." It carries the job ID and nothing else. The claim in PostgreSQL decides, so a lost, late, or repeated message cannot do harm.

## Design choices to approve

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Publishing | Lock outbox rows, send to Kafka, delete them once Kafka confirms, then commit | A crash in between sends a message twice, never zero times. During a Kafka outage the outbox grows, and submissions still succeed. |
| Delayed jobs, retries, replays | The scheduler writes the outbox row when the job is due. Only jobs due immediately get one at submission | One path covers everything that is not new. It reads Q-05 as applying to jobs that can run now. Retries start up to one scheduler tick late (about 500 ms). |
| Lost messages | The scheduler sends a job again if it was due and announced, but not claimed for 60 s. The wait doubles each time | PostgreSQL wins if Kafka loses data. A long backlog causes some duplicate messages, which the doubling limits. |
| Claiming | The worker claims the exact job named in the message. Milestone 1's polling is removed | One way to receive work. If the job is already taken, cancelled, or not due, the message is dropped. |
| Offsets | Commit only after the claim is saved. If PostgreSQL is down, wait and do not commit | Satisfies Q-11. |
| Backpressure | A worker takes messages only when it has a free slot | Waiting jobs stay visible as Kafka lag instead of hiding inside a busy worker. |
| Partitions | 12, with no message key | Allows up to 12 useful workers and divides evenly among 2, 3, 4, or 6. Job order is not guaranteed. |
| Scheduler leader | A PostgreSQL advisory lock held on one connection | No extra system to run. If the connection drops, two leaders can overlap briefly; that is safe because every action is a guarded transaction. |
| Kafka client | `franz-go` 1.22.5 against Kafka 4.4.0 | Pure Go, actively released. |
| Local Kafka | One broker, one copy of the data | Enough here because PostgreSQL can recreate every message. It says nothing about broker failover. |

### Open questions

1. **Consumer groups or share groups?** In a consumer group, each partition belongs to one worker, so a job can wait behind a worker full of long jobs while others are idle. Share groups, production-ready since Kafka 4.2, hand out messages one by one and avoid this. **Recommendation:** consumer groups. Your requirements (offset commits, partition sizing) assume them, and they are what interviewers are likely to ask about. The 60 s resend limits the wait, since the second message can land on another worker's partition. An ADR will record the alternative.
2. **Priorities (Q-16) and per-tenant limits (Q-17): now or later?** Both are SHOULD items. **Recommendation:** after Milestone 3, when the MVP is complete. Neither forces a redesign: priorities add topics, and limits add a check at claim time.

### A consequence for Milestone 3

Lag will count waiting jobs but not running ones. With an empty backlog, an autoscaler could remove workers that are busy. Those jobs would be released and rerun, not lost, but the work is wasted. Milestone 3 should therefore scale on waiting plus running jobs.

## Tasks

Each task is finished only when its proof passes. Test names are what will be created.

| # | Task | Covers | Proof |
|---|---|---|---|
| 2.1 | Add the `outbox` table and dispatch columns. `Submit` writes the job and its outbox row together | Q-05 | `store: TestSubmitWritesOutboxAtomically`: if either write fails, neither remains; a duplicate submission adds no row; a delayed job adds none |
| 2.2 | Add Kafka to the local system and tests; create the topic explicitly, with automatic creation off | | `make up` starts Kafka; `kafka: TestTopicSetup` finds 12 partitions and is safe to repeat |
| 2.3 | Publisher service | Q-05 | `publisher: TestCrashAfterSendResends`, `TestKafkaDownKeepsRows`, `TestTwoPublishersSendEachRowOnce` |
| 2.4 | Store: claim one named job; list and announce due jobs | Q-06, Q-14 | `store: TestClaimByIDOneWinner` (20 workers, one job), `TestDispatchDue`, `TestUnclaimedJobIsSentAgain` |
| 2.5 | Scheduler service with leader election; move the reaper out of the worker | Q-09, Q-12, Q-14, Q-15 | `scheduler: TestOneLeader`, `TestFollowerTakesOver` after the leader's connection is cut |
| 2.6 | Worker reads from Kafka with backpressure | Q-10, Q-11 | `worker: TestOffsetCommittedOnlyAfterClaim`, `TestDuplicateMessageRunsOnce`, `TestFullWorkerStopsTakingMessages`, plus every Milestone 1 worker test |
| 2.7 | Run 1 API, 1 publisher, 2 schedulers, and 4 workers with `make up` | Q-23 in part | `make up && make smoke` from a fresh clone |
| 2.8 | Failure checks, each in its own containers: kill 2 of 4 workers; stop Kafka for 20 s while submitting; kill the lead scheduler; kill the publisher | Rules 1–4 | `make failure-check` run three times: 0 missing, 0 unfinished, 0 wrongly dead, and proof that each failure really interrupted something |
| 2.9 | ADRs (outbox, Kafka delivery and groups, scheduler leadership); update `docs/ACCEPTANCE.md`, README, `CLAUDE.md` | G-01, G-04, G-07 | Every requirement above maps to a named passing test |

**Order:** 2.1 and 2.2 first, then 2.3 and 2.4. After those, 2.5 and 2.6 are separate packages. 2.7 to 2.9 come last. As in Milestone 1, each safety check is tested by breaking the code on purpose, and an independent agent reviews the result.

## End of milestone

1. Run `make verify`, `make smoke`, and `make failure-check` from a fresh clone and show the real output.
2. Quiz Jason on Milestone 2, plus the Milestone 1 questions still owed.
3. Update `CLAUDE.md`, then stop for approval of Milestone 3.

## Risks

- **Rebalancing:** when workers join or leave, a partition can move while its message is being handled. The next owner reads the message again, and the claim makes that harmless. Task 2.6 tests it.
- **Outbox churn:** adding and deleting rows quickly makes PostgreSQL clean up more. Milestone 4 will measure it.
- **Slower tests:** Kafka takes longer to start than PostgreSQL, so each package will share one broker and use a separate topic per test.
