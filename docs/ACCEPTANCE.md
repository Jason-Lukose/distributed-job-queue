# Acceptance: Milestones 1 and 2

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
| Q-08 | Stale tokens are rejected and counted | `store: TestFencingRejectsWorkerAfterReclaim` |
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
| Q-19 | `checksum` handler | `handlers: TestChecksum`; `make smoke` |
| Q-20 | `http_callback` to an allowlisted server, with a key | `handlers: TestHTTPCallback*`; `make smoke` |
| Q-21 | `flaky` handler with a configurable rate | `handlers: TestFlaky`; `make smoke` |
| G-02 | One documented command from a clean clone | Manual: clone, `make up`, `make smoke` |
| G-03 | CI on every pull request | `.github/workflows/ci.yml`; [a badly formatted pull request fails](https://github.com/Jason-Lukose/distributed-job-queue/pull/2) |
| G-05 | No secrets in Git | `make secrets`, also run in CI |

## Partly met

- **Q-08:** stale results are counted in memory. Exporting the count is Q-26, Milestone 3.
- **Q-02, priority:** stored and returned, but not used for ordering. Strict ordering would starve low-priority jobs; Q-16 covers this later.
