# Acceptance: Milestones 1 to 5

Each requirement and the check that proves it. `make verify` runs every Go test with the race detector. Requirements from later milestones are added when they are built.

| ID | Requirement | Proof |
|---|---|---|
| Rule 1 | Success is returned only after commit | `api: TestDatabaseOutageIsNeverFalseSuccess`; `make failure-check` finds every accepted ID |
| Rule 2 | Every accepted job reaches a final state | `store: TestReapCountsAttemptsUntilDead`; `scheduler: TestRequeuesExpiredLeaseAndAnnouncesIt`; `worker: TestSlowClaimReplyIsNotDropped`; `make failure-check` |
| Rule 3 | A worker without its lease cannot record a result | `store: TestFencingRejectsWorkerAfterReclaim`, `TestFencingRejectsExpiredLeaseBeforeReap`, `TestFencingRejectsLeaseThatExpiresWhileWaiting`; `worker: TestOutageLongerThanLeaseStopsHandler` |
| Rule 4 | Delivery is at least once; handlers are safe to repeat | `handlers: TestHTTPCallbackRepeatedKeyHasOneEffect` |
| Q-01 | Five gRPC methods | `api: TestJobLifecycle`, `TestListPaging` |
| Q-02 | Job fields | `store: TestMigrationsUpDownUp`; `buf lint` |
| Q-03 | Same key returns the original job; other content is an error | `store: TestSubmitConcurrentSameKeyCreatesOneJob`, `TestSubmitIdempotencyRules`; `api: TestIdempotencyOverTheWire` |
| Q-04 | Validate type; limit payload to 256 KB | `api: TestSubmitValidation` |
| Q-05 | Job and outbox row commit together; a publisher sends them | `store: TestSubmitWritesOutboxAtomically`; `publisher: TestCrashAfterSendResends`, `TestKafkaDownKeepsRows`, `TestTwoPublishersSendEachRowOnce` |
| Q-06 | Lease and rising fencing token on each claim | `store: TestClaimByIDOneWinner`, `TestFencingRejectsWorkerAfterReclaim`, `TestReplay` |
| Q-07 | Heartbeats extend the lease | `store: TestHeartbeatExtendsLease`; `worker: TestHeartbeatKeepsLongJob` |
| Q-08 | Stale tokens are rejected and counted | `store: TestFencingRejectsWorkerAfterReclaim`, `TestEveryRequiredMetricIsExported` |
| Q-09 | Expired leases are found and requeued | `store: TestReapCountsAttemptsUntilDead`; `scheduler: TestRequeuesExpiredLeaseAndAnnouncesIt` |
| Q-10 | Concurrency limit; clean stop on `SIGTERM` | `worker: TestConcurrencyLimit`, `TestStuckHandlerKeepsItsSlot`, `TestShutdownFinishesRunningJobAndClaimsNoMore`, `TestShutdownReleasesUnfinishedJob` |
| Q-11 | Offsets are committed only after the claim is saved | `worker: TestOffsetCommittedOnlyAfterClaim`, `TestDuplicateMessageRunsOnce`, `TestRebalancingLosesNothing` |
| Q-12 | Backoff with jitter; permanent errors not retried | `store: TestFailRetriesThenDies`, `TestFailPermanentGoesStraightToDead`; `worker: TestBackoffGrowsAndIsCapped`, `TestFailuresAreClassified` |
| Q-13 | Dead-letter state with history, and replay | `store: TestFailRetriesThenDies`, `TestReplay`; `api: TestJobLifecycle` |
| Cancel | Immediate; one winner; history stays correct (ADR 6) | `store: TestCancel`, `TestCancelRacingCompleteHasOneWinner`, `TestCancelRacingClaimClosesAttempt`; `worker: TestCancelStopsHandler` |
| Q-14 | Delayed jobs | `store: TestDispatchDue`, `TestClaimSkipsJobsThatAreNotDue`; `scheduler: TestAnnouncesDelayedJobWhenDue`; `api: TestJobLifecycle` |
| Q-15 | Several schedulers, one leader, automatic takeover | `scheduler: TestOneLeader`, `TestFollowerTakesOver`, `TestSilentLeaderIsReplaced`, `TestLeaderThatCannotWorkIsReplaced`; `make failure-check` |
| Lost message | A job nobody claimed is announced again, even if Kafka loses everything | `store: TestUnclaimedJobIsSentAgain`; `queue: TestRecoversFromRecreatedTopic`; `make failure-check` |
| Backpressure | A full worker takes no more messages | `worker: TestFullWorkerStopsTakingMessages`, `TestClaimsOnlyWhatFitsInFreeSlots` |
| Q-16 | Three priorities; low is never starved ([why](adr/0013-priorities.md)) | `queue: TestTurnsFollowShares`, `TestSharesHoldUnderBacklog`, `TestEmptyTopicGivesUpItsTurn`, `TestLowIsNotStarved`; `store: TestHeldLowJobIsNotStarved`, `TestStuckLowJobsDoNotBlockHigh`; `make fairness-check` |
| Q-17 | Limits on each tenant's running jobs and submission rate ([why](adr/0014-tenant-limits.md)) | `store: TestRunningLimitHoldsUnderConcurrency`, `TestEveryEndingFreesAPlace`, `TestSubmitRate`, `TestSubmitRateIsShared`; `scheduler: TestMissedHeldJobIsFound`; `api: TestRateLimitOverTheWire`; `make fairness-check` |
| Q-19 | `checksum` handler | `handlers: TestChecksum`; `make smoke` |
| Q-20 | `http_callback` to an allowlisted server, with a key | `handlers: TestHTTPCallback*`; `make smoke` |
| Q-21 | `flaky` handler with a configurable rate | `handlers: TestFlaky`; `make smoke` |
| Q-22 | A status page lists jobs, shows attempts, and replays dead ones | `web: TestSignIn`, `TestPages`, `TestReplay`, `TestErrors`; `make tls-check` signs in to the running page |
| Q-23 | Separate non-root containers | `Dockerfile`; `make k8s-lint` rejects a pod that may run as root |
| Q-24 | One Helm chart: probes, resource requests, disruption budgets, safe upgrades | `make k8s-lint` checks every pod against [a policy](../deploy/policy); `publisher: TestHealth`; `scheduler: TestHealth`; `make k8s-upgrade-check`; CI job `kubernetes` |
| Q-25 | Workers scale on Kafka lag plus running jobs ([why](adr/0010-autoscaling-signal.md)) | `make k8s-scale-check`; `queue: TestFailedCommitIsRetried`; `store: TestScalerLoginSeesOnlyStatus` |
| Q-26 | Metrics and a dashboard | `store: TestEveryRequiredMetricIsExported`; `scheduler: TestOnlyLeaderReportsQueue`; `api: TestRequestsAreTimed`; `make k8s-open` |
| Q-27 | One trace from the API to the handler | `tracing: TestOneTraceFromSubmitToHandler` |
| Q-28 | Alerts for old waiting jobs and dead jobs | `make alerts`; `make k8s-alert-check` |
| Q-30 | An API key for every call, one tenant for each key, and TLS to the API, PostgreSQL, and Kafka | `api: TestCallsNeedAValidKey`, `TestAKeyWorksForItsOwnTenantOnly`, `TestRevokedKeysAreForgottenInTime`, `TestKeysAreNeverWrittenDown`, `TestOnlyTLSIsAccepted`; `make tls-check` |
| F-1 | Half of the workers are killed; their jobs run again within two leases (60 s) | `make failure-check` (`workers`) |
| F-2 | Kafka is down for 60 seconds; submissions continue and the backlog clears | `make failure-check` (`kafka`) |
| F-3 | PostgreSQL is killed and restarted; calls fail, and none falsely succeeds | `make failure-check` (`postgres`); `api: TestDatabaseOutageIsNeverFalseSuccess` |
| F-4 | A worker frozen past its lease has its late work refused | `make failure-check` (`pause`); `store: TestFencingRejectsWorkerAfterReclaim` |
| F-5 | Every Kafka message arrives twice; each job has one recorded completion | `make failure-check` (`duplicates`); `worker: TestDuplicateMessageRunsOnce` |
| F-6 | A new version is deployed under load, from the previous release | `make k8s-upgrade-check` |
| Q-30 | On Kubernetes: TLS everywhere, and network rules in front of PostgreSQL, Kafka, and our pods | `make k8s-smoke`; `make k8s-network-check`; `make k8s-upgrade-check` shows that the old, unencrypted ways in are refused afterwards |
| Backlog | A long queue does not slow each submission or claim ([why](adr/0015-index-for-the-scheduler-only.md)) | `store: TestBacklogDoesNotSlowEachJob`; `make bench RATE=6000 FOR=30s` |
| Load generator | A slow server cannot hide by slowing the load down | `loadgen: TestSlowServerDoesNotSlowTheSchedule` |
| G-02 | One documented command from a clean clone | Manual: clone, `make up`, `make smoke`, `make key`, sign in at http://localhost:8081; also `make setup`, `make k8s-up`, `make k8s-smoke` |
| G-03 | CI on every pull request | `.github/workflows/ci.yml`; [a badly formatted pull request fails](https://github.com/Jason-Lukose/distributed-job-queue/pull/2) |
| G-05 | No secrets in Git | `make secrets`, also run in CI |
