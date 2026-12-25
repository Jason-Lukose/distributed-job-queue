# Milestone 1 crash check

- **Date:** 2026-12-24
- **Commit:** `ca77d71`, from a fresh clone
- **Hardware:** Apple M5 Pro; Docker 29.6.1 with 15 CPUs and 8.3 GB of memory
- **Data:** 300 synthetic jobs per run: a third each of `flaky` (20% failure rate), `checksum` (32 MiB), and `http_callback`
- **Command:** `make crash-check` (three runs at the same time, each with its own database; 5 s lease, 1 s heartbeat)

One worker is killed with `SIGKILL` while running 8 jobs, then restarted 2 s later. This tests correctness, not speed: it is not a benchmark, and it is not failure test F-1, which needs several workers under sustained load.

## Raw output

```text
== crash run 1 ==
accepted:              300
worker killed with jobs left running: 8
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        8
callbacks:             100 succeeded, 100 effects, 100 requests
PASS

== crash run 2 ==
accepted:              300
worker killed with jobs left running: 8
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        8
callbacks:             100 succeeded, 100 effects, 100 requests
PASS

== crash run 3 ==
accepted:              300
worker killed with jobs left running: 8
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        8
callbacks:             100 succeeded, 100 effects, 100 requests
PASS
```
