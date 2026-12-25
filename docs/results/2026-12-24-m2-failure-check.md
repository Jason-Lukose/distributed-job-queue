# Milestone 2 failure check

- **Date:** 2026-12-24
- **Commit:** `3f1ac04`, from a fresh clone
- **Hardware:** Apple M5 Pro; Docker 29.6.1 with 15 CPUs and 8.3 GB of memory
- **System:** 1 API, 1 publisher, 2 schedulers, 4 workers, 1 Kafka broker, 1 PostgreSQL server; 5 s lease, 1 s heartbeat
- **Data:** 300 synthetic jobs per run, plus 200 submitted during each Kafka or publisher outage; a third each of `flaky`, `checksum`, and `http_callback`
- **Command:** `make failure-check` (five failures, three rounds, two checks at a time, each with its own containers and data)

**Result:** 6,300 jobs accepted, 6,300 succeeded, 0 missing, 0 unfinished, 0 wrongly dead.

This tests correctness, not speed. It is not the formal test F-1 or F-2, which need sustained load and, for F-2, a 60 s Kafka outage. Those are Milestone 4.

"Announced again" counts jobs that nobody claimed within a minute, so the scheduler sent another message. It should be near zero except in `kafka-wipe`, where Kafka's data is erased and those jobs could only finish that way.

## Raw output

```text
== workers, run 1 ==
accepted:              300
killed 2 of 4 workers, for good
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        4
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka, run 1 ==
accepted:              300
accepted:              200
announcements waiting while kafka is down: 200
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== scheduler, run 1 ==
accepted:              300
leader 37a8c5f820b8 killed; 42cdc8631d41 took over
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        2
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka-wipe, run 1 ==
accepted:              300
accepted:              200
announcements waiting while kafka is down: 203
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       212

== publisher, run 1 ==
accepted:              300
accepted:              200
announcements waiting while the publisher is down: 200
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== workers, run 2 ==
accepted:              300
killed 2 of 4 workers, for good
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        4
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka, run 2 ==
accepted:              300
accepted:              200
announcements waiting while kafka is down: 200
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== scheduler, run 2 ==
accepted:              300
leader aac4db3b6904 killed; 67c06a2b5b20 took over
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        2
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== publisher, run 2 ==
accepted:              300
accepted:              200
announcements waiting while the publisher is down: 200
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka-wipe, run 2 ==
accepted:              300
accepted:              200
announcements waiting while kafka is down: 200
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       231

== workers, run 3 ==
accepted:              300
killed 2 of 4 workers, for good
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        4
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka, run 3 ==
accepted:              300
accepted:              200
announcements waiting while kafka is down: 200
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== scheduler, run 3 ==
accepted:              300
leader a1d448e63b63 killed; 45e055a43e7d took over
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        2
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== publisher, run 3 ==
accepted:              300
accepted:              200
announcements waiting while the publisher is down: 200
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka-wipe, run 3 ==
accepted:              300
accepted:              200
announcements waiting while kafka is down: 201
succeeded:             200
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             66 succeeded, 0 never arrived, 0 repeated
PASS
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        0
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       208
```
