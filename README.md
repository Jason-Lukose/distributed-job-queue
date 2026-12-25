# Distributed Job Queue

Applications often need slow or unreliable work, such as sending webhooks or processing files, to finish even when a server crashes. This service accepts those jobs over gRPC, runs them on workers, and keeps accepted jobs safe when a worker dies.

**Status:** Milestone 1 of 5. It runs correctly on one machine with one worker. Kafka, multiple workers, and Kubernetes come next; see [PLAN.md](PLAN.md).

## Quick start

You need Docker and `make`.

```bash
make up
```

```bash
make smoke
```

`make smoke` runs one job of each type and prints `PASS`. To stop everything and delete the local data:

```bash
make down
```

To see a crash handled, `make crash-check` kills the only worker while it is running jobs, restarts it, and checks that every accepted job still finished. It does this three times.

## How it works

```mermaid
flowchart LR
    C[Client] -->|SubmitJob| A[gRPC API]
    A -->|commit, then reply| P[(PostgreSQL)]
    W[Worker] -->|claim, heartbeat, result| P
    W --> H[Handlers: checksum, http_callback, flaky]
    W -->|reap expired leases| P
```

- **PostgreSQL is the source of truth.** The API replies only after the job is committed.
- **A claim is a lease.** A worker must keep renewing it. If the worker dies, the lease expires and the job runs again.
- **A fencing token rises on every claim.** A worker that paused and lost its lease cannot record a result over its successor's.
- **Delivery is at least once.** A job may run more than once, so handlers must be safe to repeat.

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
- **One worker.** Running several is Milestone 2.
- **Priority is stored but does not affect order yet.**
- **Cancelling does not undo effects** a running job already had.
- **No performance figures yet.** Load testing is Milestone 4.

## Cost

Everything here runs locally for free. A later milestone includes a short, optional cloud demo that costs money.
