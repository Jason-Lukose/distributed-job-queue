# Milestone 3 checks

- **Date:** 2026-12-25
- **Commit:** `a694f00`, from a fresh clone
- **Hardware:** Apple M5 Pro; Docker with 15 CPUs and 8.3 GB of memory
- **System:** a local kind cluster with three nodes; 2 API, 2 publisher, 2 scheduler, and 2 to 12 worker pods; single copies of PostgreSQL and Kafka
- **Data:** synthetic
- **Commands:** `make setup`, `make k8s-up`, then the checks below one at a time, then `make failure-check` with Docker Compose

| Check | Result |
|---|---|
| `make k8s-up` | Installed in 100 s |
| `make k8s-smoke` | PASS |
| `make k8s-scale-check` | PASS: 2 to 12 to 2 workers, no attempt used up |
| `make k8s-alert-check` | PASS: both alerts reached Alertmanager |
| `make k8s-upgrade-check` | PASS: 3,000 jobs accepted, 3,000 succeeded, no lease expired |
| `make failure-check` | PASS: 6,300 jobs accepted, 6,300 succeeded, 0 missing |

This tests correctness, not speed. The times are single observations on one laptop.

**Restarted work.** In this scale check, 11 of 96 jobs were handed back when their worker was removed. They kept their attempt but started again from the beginning, so the check took 277 s. An earlier run handed back none and took 186 s.

**Broken signals, tested by hand before this run:**

- With Kafka lag as the only signal, the scale check fails: `6 workers wanted for 96 unfinished jobs`.
- With the autoscaler's permission to read PostgreSQL removed during a burst, the number of workers stayed at 12 for the 140 s observed. It fell to 2 within 42 s of restoring the permission. Losing the Kafka signal was not tested.

## Raw output

### `make k8s-smoke`

```text
scripts/k8s.sh smoke
checksum       JOB_STATUS_SUCCEEDED after 1 attempt(s)
flaky          JOB_STATUS_SUCCEEDED after 1 attempt(s)
http_callback  JOB_STATUS_SUCCEEDED after 2 attempt(s)
PASS
```

### `make k8s-scale-check`

```text
scripts/k8s-check.sh scale
 time  queued  running  workers wanted
   1s       0        0               0
   4s      80       16               0
   7s      48       48               6
  10s      48       48               6
  13s      48       48               6
  17s      48       48               6
  20s      48       48              12
  23s      16       80              12
  26s      16       80              12
  29s      16       80              12
  32s      16       80              12
  35s      16       80              12
  38s      16       80              12
  42s      16       80              12
  45s      16       80              12
  48s      16       80              12
  51s      16       80              12
  54s      16       80              12
  57s      16       80              12
  60s      16       80              12
  63s      12       84              12
  67s      12       84              12
  70s      12       84              12
  73s      12       84              12
  76s      12       84              12
  79s      12       84              12
  82s      12       84              12
  85s      12       84              12
  88s      12       84              12
  92s       0       80              12
  95s       0       80              12
  98s       0       48              12
 101s       0       48              12
 104s       0       48              12
 107s       0       48              12
 110s       0       48              12
 113s       0       16              12
 117s       0       16              12
 120s       0       16              12
 123s       0       16              12
 126s       0       16               7
 129s       0       16               7
 132s       0       16               7
 135s       0       16               7
 139s       0       16               7
 142s       0       16               3
 145s       8        8               3
 148s       0       16               3
 151s       0       16               3
 154s       0       14               3
 157s       0       14               2
 160s       0       14               2
 164s       0       14               2
 167s       0       14               2
 170s       0       14               2
 173s       0       14               2
 176s       1       13               2
 179s       1       13               2
 182s       0        8               2
 185s       0        8               2
 189s       0        8               2
 192s       0        8               2
 195s       0        8               2
 198s       0        8               2
 201s       0        8               2
 204s       0        8               2
 207s       0        8               2
 210s       0        8               2
 214s       0        8               2
 217s       0        8               2
 220s       0        8               2
 223s       0        8               2
 226s       0        8               2
 230s       0        8               2
 233s       0        8               2
 236s       0        5               2
 239s       0        3               2
 242s       0        3               2
 245s       0        3               2
 248s       0        3               2
 251s       0        3               2
 255s       0        3               2
 258s       0        3               2
 261s       0        3               2
 264s       0        3               2
 267s       0        1               2
 270s       0        1               2
 273s       0        0               2
96 jobs: 0 in the wrong state, 0 used more than one attempt, 11 handed back by a stopping worker
PASS
PASS: 2 -> 12 -> 2 workers in 277 s
```

### `make k8s-alert-check`

```text
scripts/k8s-check.sh alert
1 jobs: 0 in the wrong state, 0 used more than one attempt, 0 handed back by a stopping worker
PASS
JobsDying reached Alertmanager after 27 s
JobsWaitingTooLong reached Alertmanager after 88 s
1 jobs: 0 in the wrong state, 0 used more than one attempt, 0 handed back by a stopping worker
PASS
PASS: both alerts arrived, and the job ran once workers were back
```

### `make k8s-upgrade-check`

```text
scripts/k8s-check.sh upgrade
== upgrading every service
upgraded after 8 s
== draining jobqueue-worker
Warning: ignoring DaemonSet-managed Pods: kube-system/kindnet-krpdj, kube-system/kube-proxy-28k9m
pod/jobqueue-worker-84497f9bd6-mpmkm evicted
pod/jobqueue-scheduler-797c48c9f7-h7lfx evicted
pod/jobqueue-publisher-799dd8f846-h9sms evicted
pod/jobqueue-worker-6f6f77fbf5-zn6j9 evicted
pod/jobqueue-scheduler-64899b9c74-btxsd evicted
pod/jobqueue-api-85db5b7c9b-4zx95 evicted
pod/jobqueue-api-7f8bcbcc65-qdbqq evicted
drained after 15 s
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

### `make failure-check`

```text
docker compose --profile tools build
 Image jobqueue-migrate:local Building 
 Image jobqueue-testserver:local Building 
 Image jobqueue-api:local Building 
 Image jobqueue-publisher:local Building 
 Image jobqueue-check:local Building 
 Image jobqueue-scheduler:local Building 
 Image jobqueue-worker:local Building 
#1 [internal] load local bake definitions
#1 reading from stdin 3.77kB done
#1 DONE 0.0s

#2 [worker internal] load build definition from Dockerfile
#2 transferring dockerfile: 1.04kB done
#2 DONE 0.0s

#3 [scheduler internal] load metadata for gcr.io/distroless/static-debian13:nonroot
#3 DONE 0.1s

#4 [api internal] load metadata for docker.io/library/golang:1.27.5-alpine
#4 DONE 0.1s

#5 [api internal] load .dockerignore
#5 transferring context: 90B done
#5 DONE 0.0s

#6 [api build 1/9] FROM docker.io/library/golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa
#6 resolve docker.io/library/golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa done
#6 DONE 0.0s

#7 [testserver base 1/1] FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
#7 resolve gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 done
#7 DONE 0.0s

#8 [scheduler internal] load build context
#8 transferring context: 3.18kB done
#8 DONE 0.0s

#9 [check build 5/9] COPY cmd cmd
#9 CACHED

#10 [check build 4/9] RUN go mod download
#10 CACHED

#11 [check build 2/9] WORKDIR /src
#11 CACHED

#12 [check build 3/9] COPY go.mod go.sum ./
#12 CACHED

#13 [check build 9/9] RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...
#13 CACHED

#14 [check build 6/9] COPY gen gen
#14 CACHED

#15 [check build 8/9] COPY migrations migrations
#15 CACHED

#16 [check build 7/9] COPY internal internal
#16 CACHED

#17 [check check 1/1] COPY --from=build /out/check /app
#17 CACHED

#18 [publisher publisher 1/1] COPY --from=build /out/publisher /app
#18 CACHED

#19 [migrate migrate 1/1] COPY --from=build /out/migrate /app
#19 CACHED

#20 [worker worker 1/1] COPY --from=build /out/worker /app
#20 CACHED

#21 [scheduler scheduler 1/1] COPY --from=build /out/scheduler /app
#21 CACHED

#22 [testserver testserver 1/1] COPY --from=build /out/testserver /app
#22 CACHED

#23 [api api 1/1] COPY --from=build /out/api /app
#23 CACHED

#24 [testserver] exporting to image
#24 exporting layers done
#24 exporting manifest sha256:e3b5b74eaf5025a74ad1d498fa74f78fa88d837aec981085a8b2ab85ec992591 done
#24 exporting config sha256:b724d8750d26da78e61cb7f6c5eddd35a903f8ec038f23416ba1a99d422f9a0f 0.0s done
#24 exporting attestation manifest sha256:731d292c23d9999242afbb093cf2b306f5c790a3064f804cc837f333ad9568b2 0.0s done
#24 exporting manifest list sha256:8dcd7ed1762201ac1738fb59a5a9d6a6f3ca84b632cb10e91392a3c7c9a5e6b8
#24 exporting manifest list sha256:8dcd7ed1762201ac1738fb59a5a9d6a6f3ca84b632cb10e91392a3c7c9a5e6b8 0.0s done
#24 naming to docker.io/library/jobqueue-testserver:local 0.0s done
#24 unpacking to docker.io/library/jobqueue-testserver:local 0.0s done
#24 DONE 0.3s

#25 [publisher] exporting to image
#25 exporting layers done
#25 exporting manifest sha256:ce02b2371d95c829cc208b161abb431f48f776b2e5fb72f330a0adc6f757a6ae done
#25 exporting config sha256:cc18f6733eb963464d8df11bc07f98f8263925ec2d4f73266a3720844ba52e9d done
#25 exporting attestation manifest sha256:fb33a6b71ffb55dca62880ce5e30831b8a598c72f85cce61b2a7b087f0c0e08a 0.1s done
#25 exporting manifest list sha256:a6696c3b0b70196dfa7f819c5d593534b719a9db8a783d9e9de55c9c753f8f3c 0.0s done
#25 naming to docker.io/library/jobqueue-publisher:local 0.0s done
#25 unpacking to docker.io/library/jobqueue-publisher:local 0.0s done
#25 DONE 0.2s

#26 [worker] exporting to image
#26 exporting layers done
#26 exporting manifest sha256:49d7df646805a1ff0fe91448d7b25ed4e6787aa3029de28e6aa5ed27b3ef13fa done
#26 exporting config sha256:ccb12977769cff0bbc36c6373534332f52de8ebc9810893f4430979ad5148eb8 done
#26 exporting attestation manifest sha256:b252fcb46236ec52966350aa6e847a9d25af87ab34b81b1c4f2da2eb5e0a46d6 0.1s done
#26 exporting manifest list sha256:c82d5af6c172a0fa6a832dca8472026b14c1222023a3053dac014749259b6ca3 0.0s done
#26 naming to docker.io/library/jobqueue-worker:local 0.0s done
#26 unpacking to docker.io/library/jobqueue-worker:local 0.0s done
#26 DONE 0.2s

#27 [check] exporting to image
#27 exporting layers done
#27 exporting manifest sha256:9c52cebb37b6280ecf846011ac04c5e50f055b5bf3708b4d6874d01d548700ff done
#27 exporting config sha256:fb25f6d214352df42bde99b11a6204b8d576d41639b0d0807d0a9157c997130d done
#27 exporting attestation manifest sha256:c6fdd97a6bb733ffc1fa554722a21c33f29fd93fc3f7e1d84d286bd5c18ec200 0.1s done
#27 exporting manifest list sha256:70413fa2f5dcbc84da56c679eb154d6e84c5101441285601401fc8053f8d0437 0.0s done
#27 naming to docker.io/library/jobqueue-check:local 0.0s done
#27 unpacking to docker.io/library/jobqueue-check:local 0.0s done
#27 DONE 0.3s

#28 [scheduler] exporting to image
#28 exporting layers done
#28 exporting manifest sha256:4d21bb6ddca6eb6a509119b8ae8ecf9db1c805a608bd18c993ad8127096f9918 done
#28 exporting config sha256:1699d9df883c44a8ebc4d5181fb91db7ab4357357123d634376767d1295e6ad4 done
#28 exporting attestation manifest sha256:4c14a863089ed38e81870806df53446e9fff38f978fc48329414d95cceda29ef 0.1s done
#28 exporting manifest list sha256:51314d965cee5d43b7632dd3ba7304a46a1ebf9691aac2cccc9a5953bdde24a1 0.0s done
#28 naming to docker.io/library/jobqueue-scheduler:local 0.0s done
#28 unpacking to docker.io/library/jobqueue-scheduler:local 0.0s done
#28 DONE 0.3s

#29 [migrate] exporting to image
#29 exporting layers done
#29 exporting manifest sha256:4714b62f4bd029179f64415f24d81e7647843c3dc468140d366f43e5ae6e821b done
#29 exporting config sha256:4bf8247c4910f2a79ac3bd78add370ad47f48b8628f5da8a280a606865bd2cf7 done
#29 exporting attestation manifest sha256:e1018dc2703403cd9faffe830ad750e8eb6f0c74a1688944177d31c901612689 0.1s done
#29 exporting manifest list sha256:874f4806457d9b3dcef8558b7f9214ea22eb7c62b3bc0fd8e430a805a178f0a8 0.0s done
#29 naming to docker.io/library/jobqueue-migrate:local 0.0s done
#29 unpacking to docker.io/library/jobqueue-migrate:local 0.0s done
#29 DONE 0.3s

#30 [api] exporting to image
#30 exporting layers done
#30 exporting manifest sha256:d5c097c34858ce48c4d4d4daa4fd3c7c0b80fa2400508bd5c9afd692f4ab0242 0.0s done
#30 exporting config sha256:c223f0955ac371ed1f766e84fd4c96eb6c6606496db303e58e71db77d59b6066 0.0s done
#30 exporting attestation manifest sha256:940b400580913d859565f300c35abd45f4fc9bf7e38455b34e30aeefebe8e2ac 0.1s done
#30 exporting manifest list sha256:bb3f018de4e80817c05d348466a50ee6ecf43f22107adab50c36c9cddee5eba9 0.0s done
#30 naming to docker.io/library/jobqueue-api:local done
#30 unpacking to docker.io/library/jobqueue-api:local 0.0s done
#30 DONE 0.3s

#31 [publisher] resolving provenance for metadata file
#31 ...

#32 [scheduler] resolving provenance for metadata file
#32 DONE 0.1s

#33 [api] resolving provenance for metadata file
#33 DONE 0.0s

#34 [worker] resolving provenance for metadata file
#34 DONE 0.1s

#31 [publisher] resolving provenance for metadata file
#31 DONE 0.1s

#35 [testserver] resolving provenance for metadata file
#35 DONE 0.0s

#36 [check] resolving provenance for metadata file
#36 DONE 0.1s

#37 [migrate] resolving provenance for metadata file
#37 DONE 0.0s
 Image jobqueue-testserver:local Built 
 Image jobqueue-publisher:local Built 
 Image jobqueue-scheduler:local Built 
 Image jobqueue-api:local Built 
 Image jobqueue-migrate:local Built 
 Image jobqueue-check:local Built 
 Image jobqueue-worker:local Built 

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

== scheduler, run 1 ==
accepted:              300
leader 7f40b3651fe1 killed; 7c5e0cf18f46 took over
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        2
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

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

== kafka-wipe, run 1 ==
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
announced again:       188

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

== scheduler, run 2 ==
accepted:              300
leader a6b20dd13e1e killed; d4e1228db5f1 took over
succeeded:             300
dead:                  0
wrongly dead:          0
missing:               0
unfinished:            0
leases expired:        2
callbacks:             100 succeeded, 0 never arrived, 0 repeated
PASS
announced again:       0

== kafka-wipe, run 2 ==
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
announced again:       225

== publisher, run 2 ==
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
leader fe02bd3ee1ba killed; a36e907ac2cd took over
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
announced again:       228
```
