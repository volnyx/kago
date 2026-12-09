# Conformance: design doc (rev 45) → code → tests

Status: ✅ implemented and tested · ⚠️ implemented with a deviation (see DEVIATIONS.md #n) · ❌ gap

## Sections

| Doc section | Implementation | Tests | Status |
| --- | --- | --- | --- |
| Summary: stdlib-only consumer-group client | `go.mod` (no requires), `kago.go` | whole suite | ✅ |
| Summary: users replace assignment | `internal/group/assign.go` `Assignor` (internal only) | `TestRangeAssignor*` | ❌ no public hook (#1) |
| Goals: classic protocol, range assignor | `internal/group/manager.go` `joinAndSync`, `assign.go` `Range` | `TestTwoMembersRebalanceAtLeastOnce`, `TestRangeAssignorTable/Property` | ✅ |
| Goals: 11 pinned APIs | `internal/wire/api.go` `Pins`, structs | `TestGoldenRequests` (asserts 11), `TestAllElevenAPIsAndProduceFetch` | ✅ |
| Goals: one conn per broker + coordinator | `internal/cluster` `Broker`, `internal/group/coord.go` | `TestConnectionsScaleWithBrokersNotPartitions` | ✅ |
| Goals: minimal API, 3 required fields | `kago.go` `Config.validate` | `TestConfigValidationAndDefaults` | ✅ |
| Goals: workers per partition, `MaxWorkers` | `internal/work/pool.go` | `TestWorkerCountFollowsAssignmentAndCap`, `TestMaxWorkersCapsConcurrencyKeepsOrder` | ✅ |
| Goals: bounded memory, fair prefetch | `internal/fetch/budget.go`, `fetcher.go` | `TestBufferedMemoryWithinBudget`, `TestFullQueueSkippedHotPartitionDoesNotStarveOthers` | ⚠️ #3 #4 |
| Goals: self-recovery made visible | `internal/status`, `group.Manager.stable` | failure-scenario tests below | ✅ |
| Goals: pluggable offset storage | `kt.OffsetStore`, `group/coord.go` `brokerStore` | `TestOffsetStore*` | ✅ |
| Non-goals | none implemented (gzip only; no producer, batch handler, KIP-392/429/848/932/227) | n/a | ✅ |
| Architecture: layering, one owner per state | manager goroutine owns group state; fetcher owns positions; pool owns partition state | `-race` on all tests | ✅ |
| Architecture: goroutine count | see #7 | `TestGoroutinesReleasedAfterFailureScenario`, leak check in `TestConsumeEverything…` | ⚠️ #7 |
| Protocol: framing, header v1 / v0 | `wire.AppendRequestFrame`, `AppendResponseFrame`, `DecodeRequestHeader` | `TestRequestFrame` | ✅ |
| Protocol: pinned versions + ApiVersions check | `conn.(*Conn).handshake` | `TestHandshakeOK`, `TestHandshakeUnsupportedVersion`, `TestUnsupportedVersionIsFatal` | ✅ |
| Codec: append encoder, sticky-error decoder | `wire/codec.go` | `TestDecoderStickyError` | ✅ |
| Codec: bounds before `make` | `Decoder.ArrayLen` | `TestArrayLenRejectsHugeCount`, fuzz | ✅ |
| Codec: hand-written structs per API | `wire/api.go` | `TestGoldenRequests`, `TestResponseRoundTrips` | ⚠️ #14 |
| RecordBatch: partial trailing | `wire.DecodeRecordSet` | `TestDecodeRecordSetPartialTrailing`, `TestPartialControlCompactedGzipBatches` | ✅ |
| RecordBatch: batch before fetch offset | same | `TestDecodeRecordSetSkipsBelowFetchOffset` | ✅ |
| RecordBatch: CRC-32C | same | `TestDecodeRecordSetCRC`, `TestCorruptBatchIsFatal` | ✅ |
| RecordBatch: control batches | same | `TestDecodeRecordSetControlAndCompacted` | ✅ |
| RecordBatch: compaction gaps, next = base+lastDelta+1 | same | same, `TestPartialControlCompactedGzipBatches` | ✅ |
| RecordBatch: gzip + codec registry | `wire.RegisterCodec`, `gzipCodec` | `TestDecodeRecordSetGzip`, `TestDecodeRecordSetUnsupportedCodecAndMagic` | ✅ |
| RecordBatch: magic v0/v1 rejected | same | same | ✅ |
| Network: pipelined FIFO, correlation check | `conn.readLoop`, `writeLoop` | `TestPipelinedOrdered`, `TestCorrelationMismatchClosesConn` | ⚠️ #6 |
| Network: `MaxResponseSize` 128 MiB | `conn.Options` default | `TestOversizedFrameClosesConn` | ✅ |
| Network: ctx cancel releases caller, conn survives | `DoTimeout` | `TestCtxCancelReleasesCallerConnSurvives` | ✅ |
| Network: request deadline closes conn | read deadline = head call's deadline | `TestResponseNeverArrivesClosesConn`, `TestStallDropKillRestart` | ✅ |
| Network: idempotent Close, first error wins | `conn.fail` (`sync.Once`) | `TestCloseFailsAllPendingAndIsIdempotent`, `TestPeerCloseFailsPending` | ✅ |
| Network: `MaxInFlight` backpressure | `Conn.sem` | `TestMaxInFlightBackpressure` | ✅ |
| Connection policy: fetch / coordinator / bootstrap | `cluster.Do` (temp seed conn closed), `group/coord.go` | `TestConnectionsScaleWithBrokersNotPartitions` | ✅ |
| Connection policy: metadata on coordinator conn | `cluster.SetMetadataConn(coord.Current)` | covered by e2e | ✅ |
| Connection policy: lazy re-dial, backoff reset | `cluster.Broker.conn`, `internal/backoff` | `TestBrokerBackoffResetsAfterSuccessfulRedial`, `TestBackoff*` | ⚠️ #16 |
| Connection policy: resolve host on every dial | `conn.Dial` per dial, no IP cache | `TestResolvesHostOnEveryDial` | ✅ |
| Connection policy: `Config.Dial` hook | `kago.go` → `conn.Options.Dial` | `TestHandshake*` (custom dial) | ✅ |
| Memory: records alias the fetch buffer | `DecodeRecordSet` sub-slices; 1 alloc per batch | `BenchmarkDecodeRecordSet` | ✅ |
| Cluster: `atomic.Pointer` snapshot | `cluster.Cluster.snap` | `TestBootstrapSnapshot` | ✅ |
| Cluster: bootstrap from shuffled seeds | `cluster.Do` | `TestBootstrapSnapshot`, `TestNeverGivesUpAndFallsBackToSeeds` | ✅ |
| Cluster: refresh triggers | `refresher` timer + `Invalidate` from hand-backs | `TestLeaderMoveShowsInNextSnapshot` | ✅ |
| Cluster: coalescing, ≥ 100 ms apart | `kick` cap 1, `MinInterval` | `TestInvalidateCoalesces` | ✅ |
| Cluster: never gives up | refresher retry loop | `TestNeverGivesUpAndFallsBackToSeeds` | ✅ |
| Cluster: every snapshot routed, early exit | `Manager.stable` → `reroute` on `Updates()` | `TestRerouteDiffMovesPartitionWithPosition` | ✅ |
| Cluster: leader epochs on Fetch | `fetch.Partition.Epoch` → `CurrentLeaderEpoch` | `TestLeaderMoveHandsBackWithPosition` (FENCED_LEADER_EPOCH) | ✅ |
| Cluster: broker lifecycle | `refreshOnce` closes removed brokers | `TestLeaderlessPartitionHasNoLeader` | ✅ |
| Cluster: partition-count change → rejoin | `Manager.countsChanged` | `TestPartitionCountChangeRejoins` | ✅ |
| Group: FindCoordinator, dedicated conn | `coordinator.Conn` | e2e | ✅ |
| Group: MEMBER_ID_REQUIRED handshake | `joinAndSync` | `TestAllElevenAPIsAndProduceFetch`, e2e | ✅ |
| Group: Sync, leader assigns | `leaderAssign` | `TestTwoMembersRebalanceAtLeastOnce` | ⚠️ #2 |
| Group: Stable: heartbeat, Load, route, workers | `Manager.assign` | `TestOffsetStoreLoadAndIntervalSaves` | ✅ |
| Group: revoke waits for in-flight handlers, then save, `OnRevoked` | `Manager.release` + `work.Pool.Revoke` | `TestRevokeWaitsForInFlightHandler`, `TestRevokeWaitsForInFlightAndCancelsContext`, `TestOffsetStoreSavesOnRevoke…` | ✅ |
| Group: leave on ctx cancel | `Manager.shutdown` → `leave` | `TestConsumeEverything…` (members = 0) | ✅ |
| Group: range assignor | `assign.go` | `TestRangeAssignorTable`, `TestRangeAssignorProperty` | ✅ |
| Group: one owner for group state | manager goroutine; heartbeat → channel | `-race` | ✅ |
| Liveness: duration of one Handle call | `work.Pool.Stuck`, `Manager.stable` | `TestLivenessIdleOutageDoesNotLeave`, `TestLivenessStuckHandlerLeavesGroup` | ⚠️ #12 |
| Fetch: throttle (KIP-219) | `Fetcher.throttleUntil` | `TestThrottleHonoured` | ✅ |
| Fetch: skip full partitions | `Fetcher.eligible` | `TestFullQueueSkippedHotPartitionDoesNotStarveOthers` | ✅ |
| Fetch: request fields | `Fetcher.request` | `TestGoldenRequests/Fetch` | ⚠️ #3 |
| Fetch: rotate partition order | `Fetcher.eligible` | `TestRotationReachesTailPartitions` | ✅ |
| Fetch: decode, enqueue with generation, return unused bytes | `Fetcher.process` | `TestBatchesTaggedWithGeneration`, `TestBufferedMemoryWithinBudget` | ✅ |
| Fetch: per broker, not per partition | `Manager.fetchers` map by broker | `TestConnectionsScaleWithBrokersNotPartitions` | ✅ |
| Routing: `route()` + diff, position moves with the partition | `group/assign.go` `route`, `Manager.reroute` | `TestRouteTable`, `TestRerouteDiffMovesPartitionWithPosition`, `TestRerouteParksThenPlaces` | ✅ |
| Memory and fairness: FIFO byte semaphore | `fetch.Budget` | `TestBudgetFIFOAndCap`, `TestBudgetCancelRemovesWaiter` | ⚠️ #4 #5 |
| Fencing stale batches | `Batch.Gen`, `pool.process` drops stale; revoke drains queues | `TestStaleGenerationDropped`, `TestRevokeWaitsForInFlightAndCancelsContext` | ✅ |
| Two positions; only consumed is committed | `fetch.Partition.Offset` vs `work.CommitPoint` | `TestHandlerErrorStopsRunAndSavesCompleted` | ✅ |
| Processing: worker count min(MaxWorkers, P) | `Pool.resizeLocked` | `TestWorkerCountFollowsAssignmentAndCap` | ✅ |
| Processing: time-sliced fair scheduler | `Pool.process` (Quantum 100 / 10 ms) | `TestFairnessWithFewerWorkersThanPartitions` | ✅ |
| Processing: commit point interface | `work.CommitPoint`, `contiguous` | `TestStrictOrderPerPartitionInParallel` | ✅ |
| Processing: panics recovered with stack | `Pool.call`, `work.PanicError` | `TestPanicRecoveredAndErrorStopsPartition`, `TestPanicStopsRun` | ✅ |
| Processing: handler error stops Run | `OnError` → `Manager.handlerErr` | `TestHandlerErrorStopsRunAndSavesCompleted` | ✅ |
| Offsets: broker store fenced by generation | `brokerStore.Save` (OffsetCommit v7) | `TestAllElevenAPIsAndProduceFetch` (ILLEGAL_GENERATION) | ✅ |
| Offsets: custom store keeps fencing | `Save(ctx, gen, …)` | `TestOffsetStoreSavesOnRevokeAndShutdownWithGenerationFencing` | ✅ |
| Offsets: save next offset (last + 1) | `contiguous.Done` | `TestConsumeEverything…` (committed 50 after 0..49) | ✅ |
| Offsets: start position, reset on OUT_OF_RANGE + event | `Fetcher.resolveOffsets`, `OffsetReset` report | `TestOffsetOutOfRangeResets`, `TestOffsetResetAfterDeletedData`, `TestStartOffsetLatest` | ✅ |
| Offsets: periodic saves, skipped when idle | `Manager.saveAsync`, `changedPoints` | `TestOffsetStoreLoadAndIntervalSaves` | ✅ |
| Offsets: no manual commit API | none exported | n/a | ✅ |
| Offsets: save on revoke and shutdown, `SkipRevokeCommit` | `Manager.release` | `TestOffsetStoreSavesOnRevoke…`, `TestSkipRevokeCommit` | ✅ |
| Error handling table | see below | | |
| Failure scenarios | see below | | |
| Testing strategy | see below | | |

## Config fields

| Field | Default | Where applied | Test |
| --- | --- | --- | --- |
| Brokers, GroupID, Topics (required) | n/a | `validate` | `TestConfigValidationAndDefaults` |
| ClientID | "kago" | `defaults` → `conn.Options.ClientID` | `TestConfigValidationAndDefaults` |
| MaxWorkers | 0 | `work.Options.MaxWorkers` | `TestMaxWorkersCapsConcurrencyKeepsOrder` |
| StartOffset | Earliest | `ResetTimestamp` -2/-1 | `TestStartOffsetLatest` |
| CommitInterval | 5 s | `Manager.stable` ticker | `TestOffsetStoreLoadAndIntervalSaves` |
| SkipRevokeCommit | false | `Manager.release` | `TestSkipRevokeCommit` |
| Offsets | nil = broker store | `group.New` | `TestOffsetStore*` |
| MaxUnavailable | 2 m | `Manager.unavailable` | `TestMaxUnavailableReturnsErrUnavailable`, `TestUnreachableAtStartupReturnsErrUnavailable` |
| SessionTimeout | 45 s | JoinGroup | e2e (fast values) |
| HeartbeatInterval | 3 s | heartbeat ticker | e2e |
| RebalanceTimeout | 5 m | JoinGroup, revoke wait, liveness | `TestLiveness*` |
| FetchMinBytes | 1 | Fetch `min_bytes` | `TestGoldenRequests/Fetch` |
| FetchMaxWait | 500 ms | Fetch `max_wait_ms` + request timeout | e2e |
| FetchMaxBytes | 50 MiB | caps `max_bytes` | `TestRotationReachesTailPartitions` (⚠️ #3) |
| PartitionMaxBytes | 1 MiB | `partition_max_bytes` | `TestFullQueueSkipped…` |
| MaxBufferedBytes | 64 MiB | `fetch.NewBudget` | `TestBufferedMemoryWithinBudget` |
| MaxBufferedPerPartition | 4 MiB | `PerPartitionCap` | `TestFullQueueSkipped…` |
| Dial | net.Dialer (15 s keepalive) | `conn.Options.Dial` | `TestResolvesHostOnEveryDial` |
| Logger | discard | everywhere | n/a |
| OnAssigned / OnRevoked | nil | `Manager.assign` / `release` | `TestTwoMembers…`, `TestRevokeWaitsForInFlightHandler` |

## Public symbols

| Symbol | File | Test |
| --- | --- | --- |
| `Handler`, `HandlerFunc`, `Middleware` | `kago.go` | `TestMiddlewareOrder` |
| `Record` | `kago.go` (converted from `kt.Record`) | e2e |
| `Decoder[T]`, `DecodeFunc[T]`, `Message[T]`, `Typed`, `JSON` | `kago.go` | `TestDecodeFuncIsADecoder`, `TestTypedJSONAndDecodeError`, `BenchmarkHandlerDecode` |
| `New`, `Consumer.Run`, `Health`, `Events` | `kago.go` | whole e2e suite |
| `Retry` | `kago.go` | `TestRetryMiddleware` (⚠️ #10) |
| `Config`, `StartOffset` | `kago.go` | `TestConfigValidationAndDefaults` |
| `OffsetStore`, `Generation` | aliases of `internal/kt` | `TestOffsetStore*` |
| `Health`, `State`, `Event`, `EventKind` (+ constants) | aliases of `internal/kt` | `TestHealthAndEventsDuringBrokerOutage` (⚠️ #8) |
| `Error`, `ErrUnavailable`, sentinels, `HandlerError`, `DecodeError` | `kago.go`, `internal/kt` | `TestErrorClasses`, `TestHandlerErrorStops…`, `TestMaxUnavailable…` (⚠️ #9) |
| `Codec`, `RegisterCodec` | `kago.go` → `wire.RegisterCodec` | `TestDecodeRecordSetUnsupportedCodecAndMagic` (⚠️ #9) |

## Error table rows

| Class | Codes | Implementation | Test |
| --- | --- | --- | --- |
| Network | EOF, reset, timeout, `ErrConnClosed` | coordinator: `coordinator.do` invalidates → rediscover; fetcher: `Fetcher.lost` hands everything back → `cluster.Invalidate` | `TestBrokerKillHandsBackEverything`, `TestWholeClusterRestart…` |
| Routing | 6, 5, 3, 74, 75 | `wire.ClassRouting` → `HandBack` → refresh → `reroute` | `TestLeaderMoveHandsBackWithPosition`, `TestLeaderCrashRecovery…` |
| Offset | 1 | `Fetcher.process` → `resolveOffsets`, warning + `OffsetReset` event | `TestOffsetOutOfRangeResets` |
| Coordinator | 15, 16; 14 retried on the same broker | `coordinator.do` invalidates on 15/16; heartbeat ignores 14; join backs off | `TestCoordinatorFailoverNoRebalance`, `TestCoordinatorMoveLoads` |
| Membership | 27, 22, 25, 79 | `onHeartbeat` → `errRejoin`; 25 clears member ID; 79 rejoins with the returned ID | `TestTwoMembers…`, `TestAllElevenAPIs…` |
| Fatal | 29, 30, 24, 35, 2, CRC | `wire.Fatal` → `*kt.Error` → `Run` returns it | `TestUnsupportedVersionIsFatal`, `TestCorruptBatchIsFatal`, `TestErrorClasses` |
| Shared backoff, ctx-aware retries | | `internal/backoff`; every loop selects on ctx | `TestBackoff*`, `TestSleepCancel` |

## Failure scenarios

| Scenario | Implementation | Test |
| --- | --- | --- |
| Visibility: `Health`, `Events`, `ErrUnavailable` | `internal/status`, `Manager.unavailable` | `TestHealthAndEventsDuringBrokerOutage`, `TestMaxUnavailableReturnsErrUnavailable`, `TestEventsUnreadNeverBlock` (⚠️ #11) |
| Leader crash: detect, hand back, park, re-route, early exit | `Fetcher.lost`, `route`, `reroute` | `TestLeaderCrashRecoveryAndLeadershipReturn`, `TestRerouteParksThenPlaces` |
| Coordinator crash/move: fetching continues, no rebalance | heartbeat goroutine rediscovers; fetchers independent | `TestCoordinatorFailoverNoRebalance` (⚠️ #13) |
| Coordinator expiry → `UNKNOWN_MEMBER_ID` → rejoin with a new member ID | `onHeartbeat` (`resetMember`) | `TestSessionExpiryUnknownMemberRejoins` |
| Failed broker returns, leadership moves back | ordinary leader-move path | `TestLeaderCrashRecoveryAndLeadershipReturn`, `TestBrokerUpAfterLeavingAndReturningToRouting` |
| Whole cluster restarts | refresh never gives up; rejoin | `TestWholeClusterRestartSameConsumerCarriesOn` |
| Fatal errors returned | `Run` | `TestUnsupportedVersionIsFatal`, `TestCorruptBatchIsFatal` |
| Unclean leader election (known gap) | reset policy only | `TestOffsetOutOfRangeResets` (reset path) |
| Stale seeds (operational note) | n/a | n/a |

## Testing strategy bullets

| Bullet | Tests | Status |
| --- | --- | --- |
| Codec golden bytes + round trips | `TestGoldenRequests`, `TestRequestFrame`, `TestResponseRoundTrips` | ⚠️ #14 |
| Fuzzing | `FuzzDecoder`, `FuzzRecordSet` (30 s each, no failures) | ⚠️ #15 |
| Connection (net.Pipe) | `internal/conn/conn_test.go` (all six cases); backoff reset in `TestBrokerBackoffResetsAfterSuccessfulRedial` | ✅ |
| Fake cluster | `internal/kfake` + `kfake_test.go` | ✅ |
| Routing | `TestRouteTable`, `TestRerouteDiff…`, `TestRerouteParksThenPlaces` | ✅ |
| Assignor | `TestRangeAssignorTable`, `TestRangeAssignorProperty` | ✅ |
| Processing | `internal/work/pool_test.go`, `TestRetryMiddleware`, `TestHandlerErrorStops…` | ✅ |
| Prefetch | `TestBufferedMemoryWithinBudget`, `TestFullQueueSkipped…`, `TestThrottleHonoured` | ✅ |
| OffsetStore | `TestOffsetStoreLoadAndIntervalSaves`, `TestOffsetStoreSavesOnRevoke…`, `TestSkipRevokeCommit` | ✅ |
| Visibility | `TestHealthAndEvents…`, `TestMaxUnavailable…`, `TestEventsUnreadNeverBlock`, `TestFullBufferNeverBlocksAndReportsDrops` | ✅ |
| Liveness | `TestLivenessIdleOutageDoesNotLeave`, `TestLivenessStuckHandlerLeavesGroup` | ✅ |
| End-to-end on the fake cluster | `TestConsumeEverything…`, `TestTwoMembers…`, `TestLeaderCrash…`, `TestCoordinatorFailover…`, `TestWholeClusterRestart…` | ✅ |
| Real brokers | `integration/` `TestSingle*`, `TestThree*` | ⚠️ #17 written, not run |
| Benchmarks | `BenchmarkDecodeRecordSet`, `BenchmarkHandlerDecode`, `BenchmarkEndToEnd` | ✅ |
| Always on: `-race`, `go vet`, goroutine check | Makefile `test`; `goroutineCheck` in two e2e tests | ✅ |

## Milestones

All eight are covered: wire (1), conn + cluster (2), kfake (3), fetch + prefetch
(4), group (5), processing + API (6), offsets (7), visibility + hardening (8).
The demo CLIs `kago-meta` (`-watch`) and `kago-tail` (`-group`) are smoke-tested
against kfake.
