# Login and TLS: what they cost, and the failure tests again

- **Date:** 2026-12-25 (the raw files say 2026-12-26 because they use UTC)
- **Commits:** `ae1aed6` with login and TLS, `a0a1dfb` without; the Kubernetes checks ran on `3f9233e`, which differs from the first only in the CI file. The three later upgrades ran on `cf8d499`, on 2026-12-26. All ran from fresh clones
- **Hardware:** Apple M5 Pro laptop; Docker with 15 CPUs and 8.3 GB of memory. Another project's idle Kubernetes cluster was using about 2 GB of it
- **Data:** synthetic
- **Raw output:** [every run](2026-12-25-m5)

## Speed

**The target is still met: 1,000 submissions a second for 10 minutes, all accepted and finished.** The limit for p99 is 100 ms.

| 10-minute run | Accepted | p50 | p99 | Slowest | Lost |
|---|---|---|---|---|---|
| [With login and TLS, 1](2026-12-25-m5/after-1.txt) | 600,000 of 600,000 | 6.5 ms | 13.8 ms | 158 ms | 0 |
| [With login and TLS, 2](2026-12-25-m5/after-2.txt) | 600,000 of 600,000 | 6.8 ms | 19.8 ms | 150 ms | 0 |
| [With login and TLS, 3](2026-12-25-m5/after-3.txt) | 600,000 of 600,000 | 6.6 ms | 10.7 ms | 225 ms | 0 |
| [Without](2026-12-25-m5/before-1.txt) | 600,000 of 600,000 | 6.6 ms | 10.7 ms | 54 ms | 0 |

The median p99 with login and TLS is 13.8 ms. It was 9.8 ms in [Milestone 4](2026-12-25-m4-load.md).

**Is login or TLS the reason?** The higher p99 comes from 7 slow minutes out of 30. To find out, both versions ran in turn, three times each for 5 minutes, and the load generator also printed when slow calls happened ([the change](2026-12-25-m5/slow-calls.patch)):

| Pair | p99 with login and TLS | p99 without |
|---|---|---|
| 1 | [10.3 ms](2026-12-25-m5/pair-1-with.txt) | [10.2 ms](2026-12-25-m5/pair-1-without.txt) |
| 2 | [9.8 ms](2026-12-25-m5/pair-2-with.txt) | [10.5 ms](2026-12-25-m5/pair-2-without.txt) |
| 3 | [10.6 ms](2026-12-25-m5/pair-3-with.txt) | [11.4 ms](2026-12-25-m5/pair-3-without.txt) |

- **No cost was measured** in these pairs.
- **Slow calls come about every 5.5 s in both versions.** The API asks PostgreSQL about each key again every 30 s, and no such pattern appears.
- **The slow minutes did not come back,** so their cause is not known. All 7 were in runs with login and TLS, and none in the run without or in the three of Milestone 4. The pairs make login and TLS an unlikely cause, but do not rule them out.

## Failure tests

**No accepted job was lost in 28 runs.** Of 60,300 accepted jobs, 60,294 succeeded and 6 ended dead after using all their attempts. The check counts a job that dies for any other reason as wrongly dead, and found none.

| Test | What happens, under steady load | Runs | What was seen |
|---|---|---|---|
| F-1 | Two of four workers are killed for good | 3 of 3 pass | All 20 interrupted jobs ran again within 31.0, 31.7, and 30.9 s |
| F-2 | Kafka is killed for 60 s | 3 of 3 pass | The backlog had started within 43.4, 43.2, and 43.4 s of Kafka's return |
| F-3 | PostgreSQL is killed and started again | 3 of 3 pass | 834, 843, and 838 calls failed; none falsely succeeded. No service restarted |
| F-4 | A worker is frozen past its leases | 3 of 3 pass | PostgreSQL refused 1, 2, and 2 late results, and 10 late heartbeats each time |
| F-5 | Every Kafka message is sent twice | 3 of 3 pass | About 2,600 messages for 1,200 jobs |
| Also | The lead scheduler is killed; the publisher is killed; Kafka loses all its data | 9 of 9 pass | |
| F-6 | On Kubernetes, the version **without** login is upgraded to this one, and a node is drained | 3 of 3 pass | 7,500 jobs each time. See below |
| F-6 | The same, from a version **with** login | 1 of 1 pass | 6,000 jobs. No call failed, and no lease expired |

**The upgrade from the version without login is not invisible.** PostgreSQL and Kafka restart to accept TLS. In each run 34 calls failed and had to be repeated, and 16, 16, and 9 leases expired, so those jobs ran again. After PostgreSQL was back, no lease expired. At the end, a client without TLS or a key was refused by the API, PostgreSQL refused a connection without TLS, and Kafka no longer listened without it.

## Other checks

| Check | Result |
|---|---|
| [`make tls-check`](2026-12-25-m5/tls-check.txt) | 18 of 18: unencrypted calls, unknown certificates, and wrong keys are refused; no password or key in the logs |
| [`make fairness-check`](2026-12-25-m5/fairness-check.txt) | Pass |
| [Kubernetes](2026-12-25-m5/kubernetes.txt): smoke, network rules, scaling, alerts, and the first upgrade ([the other three](2026-12-25-m5/upgrades.txt)) | Pass. 2 to 12 to 2 workers in 290 s; alerts after 33 and 93 s |

## What went wrong on the way

- **Too much ran at once.** Two clusters' worth of tests shared Docker's 8 GB of memory until Docker froze. Before that, five Kafka tests, the TLS check, and the alert check each failed at least once by timing out. All passed when run one at a time on a quiet machine. The TLS check now waits longer, so a busy machine is less likely to fail it.
- **A security review** found that programs could be set to use TLS to PostgreSQL without checking who answered, and that a flood of wrong keys slowed real callers. Both are fixed: only `verify-full` is accepted, and at most four keys are looked up at once.

## Limits

- The one upgrade from a version with login ran almost the same code before and after, with no database migration. It shows that a rolling upgrade loses nothing, not that a future change will be compatible.
- One laptop. The two versions were compared at 1,000 submissions a second only.
