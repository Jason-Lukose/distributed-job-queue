# Priorities and tenant limits: checks

- **Date:** 2026-12-25
- **Commit:** `47469ec`, from a fresh clone
- **Hardware:** Apple M5 Pro; Docker with 15 CPUs and 8.3 GB of memory
- **Data:** synthetic
- **Commands:** the checks below, one at a time

| Check | Result |
|---|---|
| `make verify` | PASS |
| `make fairness-check` | PASS: the flood never ran more than its limit of 16; the other tenant's jobs started within 0.27 s |
| `make k8s-smoke` | PASS |
| `make k8s-scale-check` | PASS: 2 to 12 to 2 workers, no attempt used up, 13 of 96 jobs handed back and started again |
| `make k8s-alert-check` | PASS: both alerts reached Alertmanager |
| `make k8s-upgrade-check` | PASS: 3,000 jobs accepted, 3,000 succeeded |
| `make failure-check` | PASS: 6,300 jobs accepted, 0 missing, 0 unfinished; 6,299 succeeded and 1 `flaky` job used all its attempts |
| Live upgrade from the previous version (`c00fbf5`), by hand | PASS on the second run: 3,000 jobs accepted, 0 missing, 0 unfinished; 1 `flaky` job used all its attempts |

This tests correctness, not speed. The times are single observations on one laptop.

**The first live upgrade reported a failure.** It said that 96 callbacks never arrived. The upgrade had also replaced the test server, which remembers callbacks only in memory. With the test server left in place, all 1,000 arrived.

**Do the checks notice a broken system?**

- With tenant limits off, `make fairness-check` fails. The flood ran 32 jobs at once, and the other tenant's jobs waited up to 5.3 s.
- 17 safeguards were broken one at a time, such as the tenant lock, the shares, and restarting held jobs. A test failed each time.

**An independent review** found no lost job, no breach of a limit, and no deadlock. It did find that a tenant's low jobs could block its own high ones, that the fairness check could pass by luck, and four smaller problems. Five of the six are fixed. The sixth, that the time jobs are held is not measured, is listed in [ADR 14](../adr/0014-tenant-limits.md).

## Raw output

### `make fairness-check`

```text
flood:      500 jobs, 454 submissions refused, at most 16 running (limit 16)
quiet:      20 jobs started after [269ms 63ms 71ms 70ms 88ms 94ms 96ms 127ms 26ms 45ms 59ms 54ms 66ms 86ms 81ms 97ms 91ms 108ms 21ms 35ms]
priorities: the last of 10 low jobs started 10.08s before the last of 400 high ones, after 79 high jobs had passed it
PASS
```

### `make k8s-scale-check`, end

```text
96 jobs: 0 in the wrong state, 0 used more than one attempt, 13 handed back by a stopping worker
PASS
PASS: 2 -> 12 -> 2 workers in 316 s
```

### `make k8s-upgrade-check`, end

```text
accepted:              3000
succeeded:             3000
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             1000 succeeded, 0 never arrived, 0 repeated
PASS
PASS: every pod was replaced and a node drained while jobs arrived
```

### Live upgrade, second run

```text
upgrade exit 0
(database migrations are not reversed).
== ready
jobs were still arriving when the upgrade ended
accepted:              3000
succeeded:             2999
dead:                  1
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             1000 succeeded, 0 never arrived, 0 repeated
PASS
held or woken left: 0
attempts: succeeded 2999
attempts: retryable_error 247
```
