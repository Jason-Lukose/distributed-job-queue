# Plan: Milestone 3, Kubernetes

**Status:** draft, waiting for approval.

**Goal:** one command installs the whole system on a local Kubernetes cluster, where workers scale with the work, and dashboards, traces, and alerts show what it is doing. This completes the MVP.

**Covers:** Q-23 to Q-28. Finished plans: [Milestone 1](docs/plans/milestone-1.md), [Milestone 2](docs/plans/milestone-2.md).

**Not in this milestone:** load targets and the formal failure tests F-1 to F-6 (Milestone 4); Terraform and GKE (Milestone 5). Everything here runs locally for free.

## How it will work

```text
kind cluster
  jobqueue chart:  API x2, publisher x2, scheduler x2, workers x2 to 12, migration job
  local add-ons:   PostgreSQL, Kafka, test server (one of each)
  KEDA:            waiting + running jobs -> number of workers
  Prometheus:      scrapes every service -> Grafana dashboard, alerts
  Jaeger:          one trace per job, from SubmitJob to the handler
```

`make up` with Docker Compose stays as the quick way to run the system.

## Design choices to approve

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Autoscaling signal | KEDA adds two numbers: Kafka lag (waiting) and running jobs from PostgreSQL. Aim for one worker per 8, its number of slots | Offsets are committed at claim time, so lag alone would remove busy workers. KEDA normally follows the *highest* signal; its `scalingModifiers` formula can add them. KEDA then needs PostgreSQL access: a separate login that can read only the `status` column. |
| Worker limits | 2 to 12. Scale up at once; scale down slowly | 12 is the partition count, so more would sit idle. At least 2, so losing one does not stop work. |
| Scaling down safely | Pods get 60 s to stop. Unfinished jobs are released and their attempt refunded, as today | A long job can still be interrupted and rerun. |
| Database changes | A migration job runs before each install or upgrade. Changes must work with the previous version too | Old and new pods overlap during an upgrade. Removing a column will take two releases. |
| Queue metrics | The lead scheduler measures queue depth and the oldest waiting job. Other metrics come from the service that does the work | Avoids every replica running the same query. If no scheduler leads, the metric disappears, so an alert covers that too. |
| Metric labels | Job type and outcome only, never tenant or job ID | Those would create unlimited time series. Traces and logs carry job IDs. |
| Tracing | The trace context is saved with the job in PostgreSQL. The publisher and the worker both continue it. Kafka messages still carry only the job ID | Works for delayed jobs, retries, and messages sent again. Adds one column. |
| Health checks | API: as now. Publisher and scheduler: fail if their loop stops moving. Worker: only that the process answers. None fails because PostgreSQL or Kafka is down | Restarting pods does not fix a database outage and would interrupt jobs. |
| PostgreSQL and Kafka | Simple single copies in a separate local chart. The main chart takes their addresses as settings | Production would use managed services or operators. This says nothing about database failover. |
| gRPC balancing | A headless service, with the client spreading calls | gRPC keeps one connection open, so a normal service would send all calls to one pod. |

## Decisions for you

1. **Which monitoring setup?** **Recommendation:** the community `kube-prometheus-stack` chart. It is what many teams run, and it includes Prometheus, Alertmanager, and Grafana. It is heavy, so its unused parts will be switched off. The alternative is hand-written manifests: lighter, but less like real use.
2. **When to do the SHOULD items?** **Recommendation:** right after this milestone, before load testing, add priorities (Q-16) and tenant limits (Q-17), because both change how jobs are claimed and so change the numbers. Do login and TLS (Q-30) before the cloud demo. The dashboard page (Q-22) comes last, since Grafana and the API cover most of it.

## Tasks

Each task is finished only when its proof passes. Test names are what will be created.

| # | Task | Covers | Proof |
|---|---|---|---|
| 3.1 | Metrics and health endpoint in every service, on a separate port | Q-26 | `metrics: TestEveryRequiredMetricIsExported` runs jobs that succeed, retry, die, lose a lease, and finish late, then checks each number; `scheduler: TestOnlyLeaderReportsQueue`; health tests with a stuck loop and with PostgreSQL down |
| 3.2 | Tracing from `SubmitJob` to the handler | Q-27 | `TestOneTraceFromSubmitToHandler` through real Kafka, including a retry and a delayed job |
| 3.3 | Retry failed offset commits, so lag stays true | Q-25 | `worker: TestFailedCommitIsRetried`: lag reaches 0 without a new message |
| 3.4 | Helm chart: four services, migration job, probes, resource requests, disruption budgets, non-root with a read-only disk | Q-23, Q-24 | `helm lint` and `kubeconform` in `make verify`; a test that every pod sets the required fields |
| 3.5 | Local cluster: kind, add-ons, `make k8s-up`, `make k8s-smoke`, `make k8s-down` | Q-24 | `make k8s-up && make k8s-smoke` from a fresh clone |
| 3.6 | Autoscaling with KEDA | Q-25 | `make k8s-scale-check`: a burst of jobs raises workers from 2; busy workers stay while lag is 0; workers return to 2; no lease expires and no attempt is wasted |
| 3.7 | Grafana dashboard and alerts, stored as code | Q-26, Q-28 | `promtool test rules` for each alert, firing and not firing; `make k8s-alert-check` stops the workers and creates dead jobs, then sees both alerts reach Alertmanager |
| 3.8 | Upgrade and node drain under load | Q-24, rule 2 | `make k8s-upgrade-check`: upgrade and drain while jobs run; 0 missing, unfinished, or wrongly dead, and proof that pods were replaced while busy |
| 3.9 | CI job that installs the chart on kind and runs the smoke test | G-03 | The job passes on the pull request |
| 3.10 | ADRs (autoscaling signal, tracing through the outbox, health checks); update the README with a dashboard screenshot, `docs/ACCEPTANCE.md`, `CLAUDE.md` | G-01, G-04, G-07 | Every requirement above maps to a passing check |

**Order:** 3.1 to 3.3 change Go code. 3.4 and 3.5 come next, then 3.6 and 3.7, which do not depend on each other. 3.8 to 3.10 come last. As before, each safeguard is broken on purpose to confirm that a test notices, and an independent agent reviews the result.

## Tools

Checked on 2026-12-24. All are free and run locally. `make setup` would install the command-line tools into `./bin`, not system-wide.

| Tool | Version | Note |
|---|---|---|
| kind | 0.33.0, node image 1.36.4 | kind's default is Kubernetes 1.37, but KEDA 2.21 is tested only on 1.34 to 1.36 |
| KEDA | 2.21.2 | |
| Helm | 4.3.3 | |
| kubeconform | 0.8.0 | Checks manifests against the Kubernetes schemas |
| kube-prometheus-stack | 96.9.5 | Prometheus, Alertmanager, Grafana |
| Jaeger | 2.23.0 | Shows traces |
| Prometheus Go client | 1.25.0 | |
| OpenTelemetry Go | 1.48.0 | |

## Risks

- **Memory:** Docker has about 8 GB here. If the cluster, monitoring, and 12 workers do not fit, I will lower limits first and tell you before asking for more memory.
- **Scaling delay:** KEDA checks on an interval and pods take time to start, so short bursts may finish before new workers help. The check will use a long enough burst, and real timings will be reported.
- **Wrong lag:** repeated announcements count as lag until a worker drops them, which can add workers briefly. That wastes a little capacity but cannot lose a job.

## End of milestone

1. Run `make verify` and every `k8s` check from a fresh clone and show the real output.
2. Quiz Jason on Milestone 3, plus any questions still owed.
3. Update `CLAUDE.md`, then stop for approval of Milestone 4.
