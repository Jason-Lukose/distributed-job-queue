# Plan: Milestone 5, login and a cloud demo

**Status:** draft of 2026-12-25, waiting for approval. Nothing is built, installed, or paid for.

**Goal:** callers must prove who they are, traffic is encrypted, and the whole system runs on Google Cloud for a few hours, is recorded, and is then removed completely.

**Covers:** Q-29 (Terraform), Q-30 (login and TLS), G-13 and G-14 (cost), G-17 (recorded demo), and G-18 (case study). Finished plans: [Milestone 1](docs/plans/milestone-1.md), [Milestone 2](docs/plans/milestone-2.md), [Milestone 3](docs/plans/milestone-3.md), [priorities and tenant limits](docs/plans/priorities-and-limits.md), [Milestone 4](docs/plans/milestone-4.md).

**Not included:** the status page (Q-22), which stays last; recurring jobs (Q-18); and a permanent public service. The limits found in Milestone 4 also stay as they are.

**Two parts, with a stop between them:**

- **Part A, login and TLS.** Local and free.
- **Part B, the cloud.** Starts only after Part A is merged and Jason approves the spending separately.

## Part A: login and TLS

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Login | An API key for each caller, sent with every call. PostgreSQL stores only a hash of it | Simple, and needs no other service. Keys do not expire by themselves, so they can be revoked. |
| What a key allows | One tenant. Using another tenant's name is refused | Makes the tenant a real boundary; today it is only a label. |
| Speed | The API remembers a key for 30 seconds | Avoids a database query on every call. A revoked key can therefore work for up to 30 seconds more. |
| TLS | Client to API, and every service to PostgreSQL and Kafka. Kafka also checks each service's certificate | Covers all job traffic. Metrics and health checks stay unencrypted, and network rules limit who can reach them. |
| Certificates | cert-manager v1.22.0 on Kubernetes; a setup container for Docker Compose | `make up` stays one command and runs what is deployed. It adds one more thing that can break. |

## Part B: the cloud

| Topic | Proposal | Why, and the downside accepted |
|---|---|---|
| Cluster | GKE in one zone of `us-central1`, with two `e2-standard-4` machines: 8 CPUs and 32 GB in total | The requirements name GKE. One zone keeps it cheap but does not survive the loss of that zone. |
| Version | Kubernetes 1.36, the current default of Google's Regular channel | It is what the chart is already tested on. |
| Access | No public address for the API. It is reached through a tunnel from this laptop | The demo is recorded, so nobody else needs access. Less to attack and less to pay. |
| Terraform | Version 1.17.3 with the Google provider 8.12.0. State is kept in a private storage bucket. Login uses Jason's own `gcloud` session | Nothing secret in Git. The bucket has to be created first and deleted last. |
| Images | A private Google registry, removed with everything else | Built for Intel processors, because this Mac's own images would not run there. |
| Commands | `make cloud-up`, `make cloud-check`, `make cloud-down`, and `make cloud-leftovers` | The last one lists anything that still exists and could cost money. |

## Cost

List prices read from Google's pages on 2026-12-25, for `us-central1`:

| Item | Per hour |
|---|---|
| Two `e2-standard-4` machines ([$0.134 each](https://cloud.google.com/products/compute/pricing/general-purpose)) | $0.27 |
| Cluster fee ([$0.10](https://cloud.google.com/kubernetes-engine/pricing); a monthly credit covers one such cluster) | $0.10 |
| Disks, about 150 GB ([prices](https://cloud.google.com/compute/disks-image-pricing)) | $0.02 |
| Two machine addresses ([$0.005 each](https://cloud.google.com/vpc/network-pricing)) | $0.01 |
| **Total** | **about $0.40** |

- **Expected:** two sessions of four hours, one to rehearse and one to record, come to about **$3.20**. Storage for images and Terraform state, and network traffic, are extra. They should be small, but their prices are not checked yet.
- **If it were forgotten:** about $10 a day, or $290 a month.
- **Google will not stop the spending for us.** A budget only sends emails, and costs can take a day to appear. Google's newer [spending caps](https://docs.cloud.google.com/billing/docs/how-to/budgets-spend-caps) do not cover GKE or virtual machines.

**So there are four protections:**

1. **Free trial, if Jason can still get one.** It gives [$300 of credit for 90 days](https://docs.cloud.google.com/free/docs/free-cloud-features), and nothing is billed unless Jason upgrades the account. This is the only real limit.
2. **A $10 budget** with emails at 25%, 50%, and 100%. `make cloud-up` refuses to start without it.
3. **Teardown is tested first,** on an almost empty environment, before anything larger is created.
4. **Every session ends with** `make cloud-down` and `make cloud-leftovers`, and the output is saved.

## Decisions for Jason

1. **Google account.** I recommend a new free trial, if you have never used Google Cloud. The other choice is a paid account, where a mistake costs real money.
2. **PostgreSQL.** I recommend running it inside the cluster on a Google disk, as now. It adds no cost and is simple to remove. The other choice is Google's managed Cloud SQL, which is closer to real production and adds about $0.14 an hour, but has more to set up and to remove.

## Tasks

Each task is finished only when its proof passes.

**Part A**

| # | Task | Covers | Proof |
|---|---|---|---|
| 1 | API keys: create, list, revoke | Q-30 | API tests: no key, a wrong key, and a revoked key are refused; the database holds no key; no key appears in logs |
| 2 | A key works for its own tenant only, in all five methods | Q-30 | One API test for each method that tries another tenant's jobs |
| 3 | TLS to the API, PostgreSQL, and Kafka, with network rules | Q-30 | Tests that an unencrypted connection, and one with an unknown certificate, are refused |
| 4 | Certificates and a first key in Compose and in the chart | G-02, Q-30 | From a fresh clone: `make up`, `make smoke`, `make k8s-up`, `make k8s-smoke` |
| 5 | Upgrade from the version without login | F-6 | `make k8s-upgrade-check`, no job lost |
| 6 | Measure the cost of login and TLS; repeat the failure tests | G-10, G-11 | Three 10-minute runs at 1,000 a second beside the Milestone 4 result; `make failure-check` |

**Stop: show results, quiz, merge, and approve the spending.**

**Part B**

| # | Task | Covers | Proof |
|---|---|---|---|
| 7 | Terraform and the four commands, checked without creating anything | Q-29 | `terraform validate` and format check in CI; the secret scanner passes |
| 8 | Jason: account, budget, and `gcloud` login | G-14 | `make cloud-up` refuses to start without the budget |
| 9 | Create and remove an almost empty environment | G-14 | `make cloud-leftovers` prints nothing |
| 10 | Rehearsal: install, smoke test, worker scaling, killed workers, an upgrade, and a drained machine | Q-24, Q-25 | The existing checks pass on GKE with no job lost |
| 11 | Speed on a real cloud disk | G-09, G-10 | Three 10-minute runs, published with the machine types, whatever the result |
| 12 | Remove everything, then create it again to record | Q-29, G-17 | A 3 to 5 minute video that opens with the user's problem |
| 13 | Final removal, cost report, README, and case study | G-13, G-16, G-18 | `make cloud-leftovers` prints nothing; the actual cost is in the README |

**What only Jason can do:** create the Google account, enter payment details, accept Google's terms, sign in, and narrate the video. I will prepare the script and the commands.

**To install, into `./bin` like the other tools:** Terraform. Google's `gcloud` command is also needed, and I will ask before installing it.

## Risks

- **The trial may allow too few CPUs.** Other sites say 8 or 12, and Google's page does not give a number. The plan fits in 8. A trial account cannot ask for more, so it will be checked before the cluster is created.
- **Two machines are small** for the whole system plus monitoring and a load generator. The target of 1,000 a second may not be reached. If so, the real number is published.
- **Login changes every client call.** Clients will send a key before the API demands one, so that an upgrade loses nothing.
- **Leftovers cost money.** Disks created by Kubernetes can outlive the cluster, because Terraform does not know about them. `make cloud-down` removes them first.
- **Secrets in the video.** Keys are temporary, and the recording is checked before it is published.

## End of this milestone

1. Run every local check from a fresh clone, and show the real output of the cloud session and of the removal.
2. Quiz Jason on login, TLS, and the cloud design. The four topics that the requirements name are still open: outbox, leases, fencing tokens, and at-least-once delivery.
3. Update `CLAUDE.md`, then stop. The status page (Q-22) is the only part left after this.
