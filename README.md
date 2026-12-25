# Distributed Job Queue

Applications often need slow or unreliable work, such as sending webhooks or processing files, to finish even when a server crashes. This service accepts those jobs over gRPC, runs them on workers, and keeps accepted jobs safe when a worker, the scheduler, or Kafka fails.

**Status:** Milestone 3 of 5. The system runs on Docker Compose or on a local Kubernetes cluster, with autoscaling, a dashboard, alerts, and traces. Priorities and per-tenant limits come next, then load testing; see [PLAN.md](PLAN.md).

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

To see failures handled, `make failure-check` kills two workers, Kafka, the lead scheduler, and the publisher, and also erases Kafka's data. Each happens in its own copy of the system while it is busy. It then checks that every accepted job finished. It does this three times and takes about eight minutes. Results are in [docs/results](docs/results).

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
| `make k8s-upgrade-check` | Every pod is replaced and a node is drained while jobs arrive. No job is lost. |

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
- **Priority is stored but does not affect order yet.**
- **Cancelling does not undo effects** a running job already had.
- **At most 12 workers**, one for each Kafka partition.
- **Removing a worker can restart a long job.** Kubernetes does not know which workers are busy. A job that cannot finish within 20 seconds is handed back and starts again on another worker.
- **No performance figures yet.** Load testing is Milestone 4.

## Cost

Everything here runs locally for free. A later milestone includes a short, optional cloud demo that costs money.
