# Plan: Milestone 5, finish locally

**Status:** changed 2026-12-25. Jason decided that this project spends no money, so there is no cloud demo. It stays a local project that anyone can read and run from GitHub. **Built 2026-12-25.** Every task is done except recording the video, which is Jason's. [Results](docs/results/2026-12-25-m5-login-and-tls.md).

**Goal:** callers must prove who they are, traffic is encrypted, and a visitor on GitHub can see in a few minutes what the project does.

**Cost:** nothing. No cloud account, free trial, or paid service.

**Covers:** Q-30 (login and TLS), Q-22 (status page), G-17 (recorded demo), and G-18 (case study). Finished plans: [Milestone 1](docs/plans/milestone-1.md), [Milestone 2](docs/plans/milestone-2.md), [Milestone 3](docs/plans/milestone-3.md), [priorities and tenant limits](docs/plans/priorities-and-limits.md), [Milestone 4](docs/plans/milestone-4.md).

**Dropped:** the Google Cloud demo and Terraform (Q-29, a SHOULD). The Helm chart is tested on a local Kubernetes cluster instead. Recurring jobs (Q-18, a COULD) are not included either.

## Part A: login and TLS

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Login | An API key for each caller, sent with every call. PostgreSQL stores only a hash of it | Simple, and needs no other service. Keys do not expire by themselves, so they can be revoked. |
| What a key allows | One tenant. Using another tenant's name is refused | Makes the tenant a real boundary; before, it was only a label. |
| Speed | The API remembers a key for 30 seconds | Avoids a database query on every call. A revoked key can therefore work for up to 30 seconds more. |
| TLS | Client to API, and every service to PostgreSQL and Kafka. Kafka also checks each service's certificate | Covers all job traffic. Metrics and health checks stay unencrypted, and network rules limit who can reach them. |
| Certificates | cert-manager v1.22.0 on Kubernetes; a setup container for Docker Compose | `make up` stays one command and runs what is deployed. It adds one more thing that can break. |

Each task is finished only when its proof passes.

| # | Task | Covers | Proof |
|---|---|---|---|
| 1 | API keys: create, list, revoke | Q-30 | API tests: no key, a wrong key, and a revoked key are refused; the database holds no key; no key appears in logs |
| 2 | A key works for its own tenant only, in all five methods | Q-30 | One API test for each method that tries another tenant's jobs |
| 3 | TLS to the API, PostgreSQL, and Kafka, with network rules | Q-30 | Tests that an unencrypted connection, and one with an unknown certificate, are refused |
| 4 | Certificates and a first key in Compose and in the chart | G-02, Q-30 | From a fresh clone: `make up`, `make smoke`, `make k8s-up`, `make k8s-smoke` |
| 5 | Upgrade from the version without login | F-6 | `make k8s-upgrade-check`, no job lost |
| 6 | Measure the cost of login and TLS; repeat the failure tests | G-10, G-11 | Three 10-minute runs at 1,000 a second beside the Milestone 4 result; `make failure-check` |

## Part B: for visitors

| # | Task | Covers | Proof |
|---|---|---|---|
| 7 | A small web page: lists jobs, filters by status, shows attempts, and replays dead jobs | Q-22 | A test of each action, and a check in the browser |
| 8 | A short animation of a worker being killed and its jobs finishing, at the top of the README | G-16 | It plays on GitHub |
| 9 | One-page case study | G-18 | Every number links to raw output |
| 10 | Script for a 3 to 5 minute video, which Jason records | G-17 | The script opens with the user's problem |

## Risks

- **Login changes every client call.** Clients will send a key before the API demands one, so that an upgrade loses nothing.
- **Certificates add steps to `make up`,** which must stay one command that works from a clean clone.
- **Secrets in the video.** Keys are temporary, and the recording is checked before it is published.

## End of this milestone

1. Run every check from a fresh clone and show the real output.
2. Quiz Jason. The four topics that the requirements name are still open: outbox, leases, fencing tokens, and at-least-once delivery.
3. Update `CLAUDE.md`. The project is then finished.
