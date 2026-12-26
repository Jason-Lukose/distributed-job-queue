# Distributed Job Queue

Applications often need slow or unreliable work, such as sending webhooks or processing files, to finish even when a server crashes. This service accepts those jobs over gRPC, runs them on workers, and keeps accepted jobs safe when a worker, the scheduler, or Kafka fails.

**Status:** Milestone 4 of 5. The system runs on Docker Compose or on a local Kubernetes cluster, with autoscaling, a dashboard, alerts, and traces. Its speed and its behaviour in failures have been measured. Login, TLS, and a short cloud demo come next; see [PLAN.md](PLAN.md).

## Measured results

On one laptop, with disk flushes slowed to about 4 ms to stand in for a real disk:

| Question | Result |
|---|---|
| Does it keep up with 1,000 submissions a second for 10 minutes? | Yes, in three runs of 600,000 jobs. p99 latency was [9.8 ms](docs/results/2026-12-25-m4-load.md) |
| Where does it stop keeping up? | Workers finish about 1,200 to 1,600 small jobs a second. Submissions stay fast up to about 2,500 a second and [collapse at 4,000](docs/results/2026-12-25-m4-load.md#what-limits-it-now) |
| Are accepted jobs lost when parts fail? | None, in [27 failure tests](docs/results/2026-12-25-m4-failures.md) |

## Quick start

You need Docker and `make`.

```bash
make up
```

```bash
make smoke
```

This starts one API, one publisher, two schedulers, and four workers. `make smoke` runs one job of each type and prints `PASS`. To stop everything and delete the local data:

```bash
make down
```

To see failures handled, `make failure-check` kills workers, Kafka, PostgreSQL, the lead scheduler, and the publisher. It also freezes a worker, sends every Kafka message twice, and erases Kafka's data. Each happens in its own copy of the system while it is busy, and every accepted job must then finish. It does this three times and takes about eight minutes.

`make bench RATE=1000 FOR=60s` measures speed at a fixed rate and shows where the time goes.

`make fairness-check` lets one tenant flood the queue while another submits a few jobs, then puts low-priority jobs behind many high ones. It takes about a minute.

## On Kubernetes

You also need Go 1.27 and `kubectl`, and about 6 GB of memory for Docker. This creates a local [kind](https://kind.sigs.k8s.io) cluster and installs everything on it. Your own `kubectl` settings are not touched.

```bash
make setup
```

```bash
make k8s-up
```

```bash
make k8s-smoke
```

`make k8s-open` shows the dashboard, Prometheus, Alertmanager, and traces on this machine. `make k8s-down` deletes the cluster.

![Dashboard during a burst of jobs](docs/images/dashboard.png)

| Check | What it proves |
|---|---|
| `make k8s-scale-check` | A burst of jobs adds workers, running jobs keep them, and then the number falls back. No job loses an attempt. |
| `make k8s-alert-check` | With the workers stopped, and after a job dies, the right alerts reach Alertmanager. |
| `make k8s-upgrade-check` | The previous release is upgraded to this one, with its database migrations, and a node is drained, all while jobs arrive. No job is lost. |

The Helm chart is in [deploy/chart/jobqueue](deploy/chart/jobqueue). It does not include PostgreSQL or Kafka; [deploy/local](deploy/local) has simple single copies for this cluster only.

## How it works

```mermaid
flowchart LR
    C[Client] -->|SubmitJob| A[gRPC API]
    A -->|job + outbox row, one commit| P[(PostgreSQL)]
    P -->|outbox rows| B[Publisher]
    B -->|job ID| K[Kafka]
    K --> W[Workers]
    W -->|claim, heartbeat, result| P
    W --> H[Handlers: checksum, http_callback, flaky]
    S[Scheduler, one leader] -->|announce due jobs, reap expired leases| P
```

- **PostgreSQL is the source of truth.** The API replies only after the job is committed. A Kafka message is only a hint that a job may be ready, so a lost or repeated one does no harm.
- **A claim is a lease.** A worker must keep renewing it. If the worker dies, the lease expires and the job runs again.
- **A fencing token rises on every claim.** A worker that paused and lost its lease cannot record a result over its successor's.
- **Delivery is at least once.** A job may run more than once, so handlers must be safe to repeat.
- **Three priorities share the workers** 6 to 3 to 1, so urgent jobs start sooner and low ones still run.
- **Each tenant has limits:** by default 48 running jobs and 100 submissions a second. Jobs over the first wait in PostgreSQL without delaying other tenants. Calls over the second fail with `RESOURCE_EXHAUSTED`.
- **Workers scale on waiting plus running jobs.** Kafka's own count of waiting messages falls to zero while workers are still busy.
- **One trace follows each job** from `SubmitJob` to its handler, through delays and retries.

The reasoning and the trade-offs are in [docs/adr](docs/adr).

## API

`SubmitJob`, `GetJob`, `ListJobs`, `CancelJob`, and `RetryJob`, defined in [jobqueue.proto](proto/jobqueue/v1/jobqueue.proto). The API listens on `localhost:50051`.

| Job type | Payload |
|---|---|
| `checksum` | `{"seed": 1, "size_bytes": 1048576}` |
| `flaky` | `{"seed": 1, "fail_rate": 0.3, "duration_ms": 100, "permanent": false}` |
| `http_callback` | `{"url": "http://testserver:8080/callback", "body": "{}"}`; the host must be in `CALLBACK_ALLOWLIST` |

## Development

You also need Go 1.27. `make setup` installs the other tools into `./bin`, and `make verify` runs everything CI runs. Run `make help` for the rest. [docs/ACCEPTANCE.md](docs/ACCEPTANCE.md) maps each requirement to its test.

## Known limitations

- **No authentication or TLS.** The tenant is a label, not a security boundary, so the API is published only on localhost.
- **One Kafka broker and one PostgreSQL server.** Stopping either delays jobs until it returns. Losing PostgreSQL's disk loses jobs.
- **A job can wait behind a busy worker** while another is idle, because each Kafka partition belongs to one worker ([why](docs/adr/0008-kafka-consumer-groups.md)).
- **A high-priority job can still wait** for a free slot. Running jobs are never interrupted.
- **Tenant limits are changed with SQL**, in the `tenants` table.
- **Cancelling does not undo effects** a running job already had.
- **At most 12 workers**, one for each partition of a Kafka topic.
- **Removing a worker can restart a long job.** Kubernetes does not know which workers are busy. A job that cannot finish within 20 seconds is handed back and starts again on another worker.
- **Too many submissions make it slower, not just full.** Past about 2,700 a second, calls time out and throughput falls. The API does not yet refuse calls early ([why](docs/results/2026-12-25-m4-load.md#what-limits-it-now)).
- **After a sudden Kafka outage, delayed jobs and retries can start late,** by up to about a minute ([why](docs/adr/0015-index-for-the-scheduler-only.md)).

## Cost

Everything here runs locally for free. A later milestone includes a short, optional cloud demo that costs money.
