# Plan: Milestone 4, proof

**Status:** built 2026-12-25; waiting for approval to merge. Results: [speed](docs/results/2026-12-25-m4-load.md) and [failures](docs/results/2026-12-25-m4-failures.md).

**Goal:** measured numbers for speed, and formal proof that failures lose no accepted job, with a written analysis of what limits the system.

**Covers:** the four targets, failure tests F-1 to F-6, and G-09 to G-11. Finished plans: [Milestone 1](docs/plans/milestone-1.md), [Milestone 2](docs/plans/milestone-2.md), [Milestone 3](docs/plans/milestone-3.md), [priorities and tenant limits](docs/plans/priorities-and-limits.md).

**Not included:** login and TLS (Q-30, before the cloud demo), the status page (Q-22), and anything in the cloud (Milestone 5).

## Targets

If this laptop cannot reach one, the real number is published with the reason.

| Target | How it is measured |
|---|---|
| 1,000 submissions a second for 10 minutes | Accepted jobs divided by time, in three full runs. All three are shown and the median is reported |
| p99 submission latency under 100 ms at that rate | From the moment each call was due, so waiting behind a slow call counts |
| No lost job in any failure test | Every accepted ID is looked up and must have reached a final state |
| F-1 recovers within two lease periods plus drain time | Time from the kill until the last lost job is claimed again, and until the backlog is gone |

**Two speeds are reported.** Accepting 1,000 jobs a second is not the same as finishing 1,000 a second. If workers fall behind, the backlog and the time to clear it are published too.

## Design choices to approve

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Where it runs | Docker Compose on this laptop | Less overhead than the local Kubernetes cluster, and anyone can repeat it. The load generator shares the machine, so its own CPU use is reported. |
| Load | 1,000 calls a second on a fixed schedule, whether or not replies are slow. 20 tenants at 50 a second each, all three priorities, small `checksum` jobs | A generator that waits for replies hides slowdowns. Twenty tenants stay under the default limits, which remain on. Results apply to short jobs only. |
| Unclear replies | The generator repeats a failed call with the same idempotency key, as a real client should. The first try still counts in the error and latency figures | Without this, a job stored just before a crash would be missed by the check. |
| Checking 600,000 jobs | Save every accepted ID, then compare the list with PostgreSQL in one query | Asking the API for each job would take too long. The failure tests still ask the API. |
| Finding the first bottleneck | Raise the rate in one-minute steps until latency or backlog grows. Record CPU for each container, what PostgreSQL is waiting for, and its slowest statements | Points to a cause instead of a guess. The recording has a small cost, so one run without it is compared. |
| Failure tests | Extend `make failure-check` to cover F-1 to F-5 under steady load, three times each. Keep the scheduler, publisher, and Kafka-wipe checks. F-6 stays on Kubernetes | One command and one checker. It will take longer than today's seven minutes. |

**F-1 to F-6 today:**

| Test | Today | What is missing |
|---|---|---|
| F-1, kill half the workers | Runs, with 300 jobs | Steady load, and the recovery time |
| F-2, stop Kafka for 60 s | Runs, for about 20 s | The full 60 s, and the time to clear the backlog |
| F-3, restart PostgreSQL | One API test only | The whole system. It will be killed, not stopped politely, which is harder |
| F-4, pause a worker past its lease | Store tests only | A real paused container whose late result is refused |
| F-5, same Kafka message twice | Worker test only | The whole system, with messages sent twice on purpose |
| F-6, deploy a new version | `make k8s-upgrade-check`, and one upgrade by hand | Three runs, from one image version to another |

## Decisions for Jason

1. **Load generator.** I recommend extending our own checker and using k6 once to confirm its latency figures. k6 can hold a fixed rate, but it has no simple way to keep 600,000 job IDs, and those are the proof that nothing was lost. The other choice is k6 alone, which is better known but proves less.
2. **After finding the bottleneck.** I recommend fixing the first one if the change is small, then measuring again and publishing both results. Then stop. The other choice is to publish the first numbers and change nothing, which is quicker.

## Tasks

Each task is finished only when its proof passes.

| # | Task | Covers | Proof |
|---|---|---|---|
| 1 | Load generator with a fixed schedule, plus the check of all IDs | Targets | `loadgen: TestSlowServerDoesNotSlowTheSchedule`: a server that stalls for 1 s must show in p99. Deleting one accepted job from the database must make the check fail |
| 2 | `make bench`, which records rate, latency, backlog, CPU, and PostgreSQL waits | G-09 | A one-minute run writes a complete results file. k6 at the same rate gives a similar p99; any gap is explained |
| 3 | Baseline: step up the rate, then three 10-minute runs | G-10, G-11 | Raw output of every run, including bad ones, in `docs/results/` |
| 4 | Name the first bottleneck; fix it if small, then repeat the three runs | Definition of done | Evidence from two sources, such as waits and CPU. Easing the suspected limit must change the result |
| 5 | F-1 and F-2 in full | F-1, F-2 | `make failure-check`; F-1 fails if recovery takes longer than the target |
| 6 | F-3, F-4, and F-5 against the whole system | F-3 to F-5 | `make failure-check`. Each must prove that the failure happened: calls failed, a late result was refused, a message arrived twice |
| 7 | F-6 between two versions, three times | F-6 | `make k8s-upgrade-check` |
| 8 | Written analysis, README results, `docs/ACCEPTANCE.md`, `CLAUDE.md` | G-04, G-16 | Every number in the README links to raw output |

**Order:** 1 to 4, then 5 to 7, then 8. As before, safeguards are broken on purpose to confirm that a test notices, and an independent agent reviews the result.

**Time:** the full runs need at least an hour of a quiet laptop: three times 10 minutes, twice if something is fixed. Nothing here costs money. k6 runs from its Docker image, pinned to v2.4.0.

## Risks

- **The target may be out of reach.** Each job needs several PostgreSQL commits, and the rate limit added one more. If so, the real number is the result.
- **Laptop numbers are not server numbers.** Docker on a Mac may confirm disk writes differently from a real server. The report will say so.
- **Heat and other programs** can change results. That is one reason for three runs.
- **Tables are never cleaned up,** so 600,000 jobs may slow later ones. The first and last minute of each run are compared.

## End of this milestone

1. Run `make verify`, `make bench`, `make fairness-check`, `make failure-check`, and the `k8s` checks from a fresh clone, and show the real output.
2. Quiz Jason. The requirements list explaining the outbox, leases, fencing tokens, and at-least-once delivery as part of being done, so the open questions should be answered by then.
3. Update `CLAUDE.md`, then stop for approval of Milestone 5.
