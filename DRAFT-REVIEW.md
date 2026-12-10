# Draft: expert-review fixes and chaos testing (history)

> **History.** This draft was merged into the main line and then folded into
> the rev-94 build. `CONFORMANCE.md` and `DEVIATIONS.md` are now the current
> records. Superseded by rev 94: R4 (the fatal decompression cap is replaced
> by streaming decompression with refetch; only one record over
> `MaxBufferedBytes` is an error), S2 (`Health().Lag`, `TotalLag` and
> `BufferedBytes` were removed; lag and buffered bytes are metrics), M1's
> fallback (an invalid plan now falls back to cooperative-sticky), R6's
> wording (`Health().Missing` is a bool, since a consumer has one topic), and
> P1's duplicate-topic check (`Config.Topic` is a single topic). Test names
> below are as they were then: `TestGzipBombFailsWithinLimit`,
> `TestUnlimitedCodecOutputChecked`, `TestDecompressionBombIsFatalAndNamed`
> and `TestHealthReportsLag` were replaced by `TestStream*`,
> `TestRecordLargerThanBufferIsFatalAndNamed` and `TestLagIsAMetric`.

Branch `draft/expert-review`, based on `88bac0a` (the verified build of design
doc rev 81). This is a draft for review: the design doc and the main branch
are unchanged. Every item below has a test that fails without the change,
unless noted.

## Items

| Item | Status | What changed | Proving test(s) |
| --- | --- | --- | --- |
| R1 leader assigns every member's topics | Applied | The leader looks up partition counts for the union of all members' subscriptions (one Metadata request for topics it does not know). | `TestMixedSubscriptionsAllAssigned` |
| R2 static membership | Applied | `Config.InstanceID` sends `group_instance_id` on JoinGroup, SyncGroup, Heartbeat, OffsetCommit and LeaveGroup. A static member does not send LeaveGroup on shutdown; a stuck handler still leaves. `FENCED_INSTANCE_ID` is fatal with a hint; `ErrFencedInstanceID`. kfake models static members. | `TestStaticRestartDoesNotRebalance`, `TestDuplicateInstanceIDIsFenced` |
| R3 two-phase shutdown | Applied | `Config.ShutdownTimeout` (default 20 s). Phase 1 stops fetching and lets in-flight handlers finish with live contexts while heartbeats continue; phase 2 cancels handler contexts; a reserve of min(1/4, 5 s) is kept for the save and leave. Handler contexts and heartbeats are detached from Run's ctx. | `TestShutdownLetsInFlightHandlerFinish`, `TestShutdownCancelsSlowHandlerAtDeadline`, `TestShutdownBoundedWithStuckHandler`, `TestChaosShutdownUnderLoad` |
| R4 decompression cap | Applied | Each batch decompresses with a limit of `MaxBufferedBytes`; gzip stops reading at the limit (no silent truncation); registered codecs are checked afterwards; the fatal error names `MaxBufferedBytes`. | `TestGzipBombFailsWithinLimit` (64 MiB bomb, < 16 MiB allocated), `TestUnlimitedCodecOutputChecked`, `TestDecompressionBombIsFatalAndNamed` |
| R5 self-fencing | Applied | No successful heartbeat for `SessionTimeout` means the membership is assumed lost: `MembershipLost` event, partitions revoked (handlers stop), the fenced commit is skipped, rejoin. A coordinator answering `COORDINATOR_LOAD_IN_PROGRESS` counts as alive. | `TestZombieMemberSelfFences`, `TestChaosCoordinatorLoadingLongerThanSession` |
| R6 missing and deleted topics | Applied | A missing subscribed topic emits `TopicMissing`, shows in `Health().Missing`, makes the state Degraded (never Unavailable) and is re-checked every `BackoffMax`; a deleted topic drops its partitions via rejoin. | `TestTopicCreatedAfterStart`, `TestTopicDeletedMidStream` |
| R7 advertised-listener diagnostic | Applied | After bootstrap, a DNS failure, refusal or no route to a broker's advertised address logs once at error level and emits `AdvertisedUnreachable` naming the address and `advertised.listeners`. Seeds excluded. | `TestAdvertisedListenerUnreachableIsReported` |
| R8 no-timestamp records | Applied | A timestamp of -1 decodes to the zero `time.Time`. | `TestDecodeNoTimestampIsZeroTime` |
| M1 public Assignor | Applied | `Config.Assignor` with public `Assignor` and `GroupMember`. The leader validates every plan (partition exists, member subscribes, at most once) and falls back to range for that generation if invalid. `INCONSISTENT_GROUP_PROTOCOL` hint names `Config.Assignor`. | `TestCustomAssignorEndToEnd`, `TestMismatchedAssignorsRejected`, `TestInvalidAssignorPlanFallsBack` |
| S2 lag | Applied | `Health().Lag` per owned partition (latest high watermark minus next offset to process) and `TotalLag`. Also `Health().BufferedBytes`. | `TestHealthReportsLag` |
| S3 log storms | Applied | Transitions are logged once (broker down/back, coordinator lost/found, state changes); per-retry logs moved to debug; a failing periodic save warns once per streak. A 3 s full-cluster outage went from 74 warn+ lines to 8. | `TestOutageDoesNotStormLogs` |
| P1 config validation | Applied | Also checks host:port brokers, duplicate topics, negative `ShutdownTimeout`/`RetryAttempts`, per-partition buffer above the total; clamps the per-partition default; warns about session timeouts outside broker bounds and static membership with a short session; `INVALID_SESSION_TIMEOUT` hint. Run-twice was already rejected. | `TestConfigReportsAllProblemsAtOnce`, `TestSmallBufferClampsPerPartitionDefault`, `TestRunTwiceFails`, `TestInvalidSessionTimeoutHint` |
| P2 committed leader epoch | Applied | `OffsetCommit` sends the leader epoch of the last processed record's batch (periodic, revoke, shutdown); kfake stores and returns it. | `TestDecodeRecordEpochs`, `TestCommitCarriesLeaderEpoch` |

## Chaos testing

`TestChaos` (seeded with `KAGO_CHAOS_SEED`, length `-chaos.duration`, default
30 s, skipped with `-short`): 3 brokers, topics `a` and `b` with 6 partitions
each, 3 consumers (one static, two dynamic, different `MaxWorkers`), a
producer writing about 400 records/s of 100–2000 bytes. Faults every
0.2–1.2 s: broker crash and restart with leader election and coordinator
failover, leader moves, coordinator moves with load periods, stalls, dropped
connections, throttling, clean consumer restarts, consumer crashes (all
connections cut, no commit, no leave), rolling restarts, added partitions,
garbage responses (wrong correlation ID, truncated frame, an HTTP reply's
1.1 GiB size).

Invariants checked after healing and draining: every produced record handled;
within each continuous ownership of a partition, offsets strictly increase;
committed offsets never go backwards; buffered bytes within
`MaxBufferedBytes` plus one batch per fetcher; every Run returns nil within
`ShutdownTimeout` on cancel; no goroutine leak.

Targeted scenarios (`chaos_targeted_test.go`): a stuck handler across a
rebalance, shutdown under load (no commit past what was handled), a record
larger than `MaxBufferedBytes`, garbage frames, the coordinator loading for
seconds (shorter and longer than the session), a rebalance during a 10 s
`Backoff` wait.

## Results

| Run | Seed | Faults injected | Records | Duplicates | Invariants |
| --- | --- | --- | --- | --- | --- |
| Soak, 10 min, `-race` | 1796851119988366731 | 513: broker kills 28, restarts 27, coordinator moves 70, leader moves 59, stalls 60, dropped connections 73, throttling 70, consumer crashes 27, clean restarts 35, rolling restarts 21, added partitions 8, garbage responses 35 | 219,090 | 498 (0.23 %) | all held; drained 640 ms after healing; no race reports |
| 40 s, `-race` | 1796850852432161418 | 31 | 17,545 | 48 | all held |
| 30 s, `-race` (x3, before the crash fault was added) | 1796850751584471902, 1796850783844246357, and one more | about 30 each | about 12,300 each | 0 | all held |

Duplicates appear only with consumer crashes, as at-least-once delivery
allows. The soak binary was built before the loading-coordinator fix below;
that fix is covered by its own test and the final suite runs.

Full suite: 175 tests (142 on main), `go test -race ./...` passed twice in a
row, merged statement coverage 91.3 % (with `-short`, chaos test excluded).

Fuzzing, 20 s each, no failures: `FuzzDecoder` about 396k executions,
`FuzzRecordSet` 1.48M, `FuzzFlexible` 1.28M.

## Bugs the review and the chaos tests found

- The group leader left other members' topics unassigned (R1).
- Run's ctx cancelled heartbeats at the start of shutdown, so a long drain
  could expire the member (fixed with R3/R5).
- Self-fencing first treated a loading coordinator as lost (fixed in R5).

## Decisions for the review

- Static members do not leave on shutdown, so a real scale-down leaves their
  partitions idle for up to `SessionTimeout`. Kafka behaves the same; an
  explicit option to leave anyway could be added.
- A handler stuck past `RebalanceTimeout` cannot be killed: its partitions move
  while that one call still runs, so the new owner may process the same
  record concurrently once. Inherent to Go and to Kafka's protocol; document it.
- New public API to add to the doc: `Config.InstanceID`, `Config.Assignor`,
  `Config.ShutdownTimeout`, `Assignor`, `GroupMember`, `ErrFencedInstanceID`,
  events `MembershipLost`, `TopicMissing`, `AdvertisedUnreachable`, and
  `Health` fields `Missing`, `Lag`, `TotalLag`, `BufferedBytes`.
- `Brokers` entries must now be `host:port`; a bare host is a config error.
