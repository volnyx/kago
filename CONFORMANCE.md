# Conformance: design doc (rev 94) → code → tests

Status: ✅ implemented and tested · ⚠️ implemented with a deviation (see DEVIATIONS.md #n) · ❌ gap

The one ❌ is the expected codec gap (#18). Rows are grouped by the doc's sections, then Config fields, public symbols, error rows, failure scenarios, testing bullets and milestones.

## Sections

| Doc section | Implementation | Tests | Status |
| --- | --- | --- | --- |
| Summary: consumer-group client, stdlib plus two compression libraries | `go.mod` (no requires yet), `kago.go` | whole suite | ⚠️ #18 |
| Summary: topic-centric, one consumer reads one topic | `Config.Topic`, `validate` | `TestConfigValidationAndDefaults`, `TestConfigReportsAllProblemsAtOnce` | ✅ |
| Summary: users replace offset storage, assignment, decoding, codecs, connections, metrics, logging | `OffsetStore`, `Assignor`, `Decoder[T]`, `RegisterCodec`, `Config.Dial`/`TLS`/`SASL`, `Metrics`, `Logger` | `TestOffsetStore*`, `TestCustomAssignorEndToEnd`, `TestTypedJSONAndDecodeError`, `TestRegisterCodecReplacesBuiltin`, `TestTLSAndSASLEndToEnd`, `TestMetricsInstruments`, `TestLoggerDefaultsAndComponent` | ✅ |
| Goals: cooperative-sticky by default, eager range available, static membership opt-in, room for KIP-848 | `group/assign.go` (`CooperativeSticky`, `Range`, `withhold`), `manager.go` (`Run`, `diff`, `releaseSome`), `membership.go` | `TestCooperative*`, `TestEagerRangeStillWorks`, `TestStaticRestartDoesNotRebalance`; compile-time `var _ membership = (*classic)(nil)` | ✅ |
| Goals: 13 pinned APIs | `internal/wire/api.go` `Pins`, structs (incl. `SaslHandshake` v1, `SaslAuthenticate` v1) | `TestGoldenRequests` (asserts 13), `TestAllThirteenAPIsAndProduceFetch` | ✅ |
| Goals: one conn per broker + coordinator | `internal/cluster` `Broker`, `internal/group/coord.go` | `TestConnectionsScaleWithBrokersNotPartitions` | ✅ |
| Goals: secure by configuration: TLS, SASL PLAIN/SCRAM, pluggable | `conn.clientTLS`, `conn.authenticate`, `internal/sasl`, `kago.SASL` | `TestTLS*`, `TestSASL*`, `TestTLSAndSASLEndToEnd` | ✅ |
| Goals: every codec, streamed so an oversized batch is refetched, never an error | `internal/wire/codec_*.go`, `records.go` `DecodeRecords` | `TestStreamDeliversOversizedBatchInPieces`, `TestOversizedBatchDeliveredInPieces`, `TestCodecsWithoutTheirLibraryStopRun` | ❌ #18 (gzip only) · streaming ✅ |
| Goals: minimal API, 3 required fields | `kago.go` `Config.validate` | `TestConfigValidationAndDefaults` | ✅ |
| Goals: at-least-once by default; handler failures logged, retried, then `OnHandlerError` | `work.Pool.handle`, `kago.Drop` | `TestRetryAttempts*`, `TestOnHandlerErrorDropContinuesAndErrorStops`, `TestEveryFailedTryIsLogged`, `TestDropSkipsPoisonRecordAndLogsThroughConfigLogger` | ✅ |
| Goals: workers per partition, `MaxWorkers` | `internal/work/pool.go` | `TestWorkerCountFollowsAssignmentAndCap`, `TestMaxWorkersCapsConcurrencyKeepsOrder` | ✅ |
| Goals: bounded memory, fair prefetch | `internal/fetch/budget.go`, `fetcher.go`, `MaxBatchBytes` | `TestBufferedMemoryWithinBudget`, `TestFullQueueSkippedHotPartitionDoesNotStarveOthers`, `TestStreamBombStaysWithinMemory` | ⚠️ #3 #5 |
| Goals: self-recovery made visible | `internal/status`, `group.Manager.stable` | failure-scenario tests below | ✅ |
| Goals: pluggable offset storage | `kt.OffsetStore`, `group/coord.go` `brokerStore` | `TestOffsetStore*` | ✅ |
| Goals: observability injected (metrics interface, slog) | `internal/obs`, `kago.Metrics`, `Config.Logger` | `TestMetricsInstruments`, `TestNoopMetricsZeroAlloc`, `TestLoggerDefaultsAndComponent` | ⚠️ #28 #29 |
| Non-goals | none implemented: no producer (data via kfake/CLI), batch handler, per-partition parallelism, transactions/read_committed, KIP-932/392/848/227, OAUTHBEARER/GSSAPI, `OffsetsForLeaderEpoch`, admin APIs | n/a | ✅ |
| Architecture: layering, one owner per state | manager goroutine owns group state; fetcher owns positions; pool owns partition state | `-race` on all tests | ✅ |
| Architecture: package table | the doc's packages plus `internal/sasl`, `obs`, `status`, `kt`, `backoff`, `kfake` | package tests | ⚠️ #26 |
| Architecture: goroutine count | see #7 | `TestGoroutinesReleasedAfterFailureScenario`, leak check in `TestConsumeEverything…` | ⚠️ #7 |
| Protocol: framing, header v1 / v0 | `wire.AppendRequestFrame`, `AppendResponseFrame`, `DecodeRequestHeader` | `TestRequestFrame` | ✅ |
| Protocol: pinned versions + ApiVersions check; floor Kafka 2.4 | `conn.(*Conn).handshake` (SASL pins only with SASL, #21) | `TestHandshakeOK`, `TestHandshakeUnsupportedVersion`, `TestUnsupportedVersionIsFatal` | ⚠️ #21 |
| Protocol: support level (2.4, 3.9, 4.0, latest 4.x in CI) | `docker-compose.2.4.yml`, `KAFKA_IMAGE` in the other compose files, `make integration-matrix` | `integration/` | ⚠️ #17 written, not run |
| Codec: append encoder, sticky-error decoder | `wire/codec.go` | `TestDecoderStickyError` | ✅ |
| Codec: bounds before `make` | `Decoder.ArrayLen`, `compactLen` | `TestArrayLenRejectsHugeCount`, `TestFlexiblePrimitivesRejectBadInput`, fuzz | ✅ |
| Codec: flexible-encoding primitives, tested but unused | `Encoder/Decoder` `Uvarint`, `Compact*`, `Tags` (`wire/codec.go`) | `TestFlexiblePrimitivesRoundTrip`, `TestFlexiblePrimitivesRejectBadInput`, `FuzzFlexible` | ✅ |
| Codec: hand-written structs per API | `wire/api.go` | `TestGoldenRequests`, `TestResponseRoundTrips` | ⚠️ #14 |
| RecordBatch: partial trailing | `wire.DecodeRecordSet` | `TestDecodeRecordSetPartialTrailing`, `TestPartialControlCompactedGzipBatches` | ✅ |
| RecordBatch: batch before fetch offset | same | `TestDecodeRecordSetSkipsBelowFetchOffset` | ✅ |
| RecordBatch: CRC-32C | same | `TestDecodeRecordSetCRC`, `TestCorruptBatchIsFatal` | ✅ |
| RecordBatch: control batches | same | `TestDecodeRecordSetControlAndCompacted` | ✅ |
| RecordBatch: compaction gaps, next = base+lastDelta+1 | same | same, `TestPartialControlCompactedGzipBatches` | ✅ |
| RecordBatch: four codecs, one file each, replaceable registry | `wire/codecs.go` (`Codec.NewReader`), `codec_gzip.go`, `codec_snappy.go`, `codec_lz4.go`, `codec_zstd.go` | `TestDecodeRecordSetGzip`, `TestDecodeRecordSetUnsupportedCodecAndMagic`, `TestCodecsWithoutTheirLibraryStopRun`, `TestRegisterCodecReplacesBuiltin` | ❌ #18 · ⚠️ #27 |
| RecordBatch: streamed record by record; stop at `MaxBatchBytes` at a record boundary; refetch from the next offset; skip delivered records without keeping them | `wire.DecodeRecords` (`streamSource`, `Limits`, `Truncated`), `Fetcher.process` | `TestStreamDeliversOversizedBatchInPieces`, `TestStreamSkipsDeliveredWithoutRetaining`, `TestOversizedBatchDeliveredInPieces`, `FuzzStreamDecoder` | ✅ (#34) |
| RecordBatch: only error is one record larger than `MaxBufferedBytes`, naming it | `ErrRecordTooLarge` → `Fetcher.process` message | `TestStreamRecordTooLarge`, `TestRecordLargerThanBufferIsFatalAndNamed`, `TestChaosRecordLargerThanBatch` | ✅ |
| RecordBatch: timestamps with `TimestampType`; -1 is the zero time | `DecodeRecords` (attribute bit 3) | `TestDecodeTimestampType`, `TestDecodeNoTimestampIsZeroTime`, `TestZeroTimestampsSkippedAndTimestampType` | ✅ |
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
| Connection policy: `Config.Dial` hook, TLS on top of it | `kago.go` → `conn.Options.Dial`; `conn.Dial` wraps the dialled conn in TLS | `TestHandshake*`, `TestTLSServerNameIsSetPerBroker` (custom dial) | ✅ |
| Handshake 1: TLS, server name per broker host | `conn.clientTLS` | `TestTLSServerNameIsSetPerBroker`, `TestTLSWrongCertificateFailsDial`, `TestTLSClientCertificates` | ⚠️ #19 #20 |
| Handshake 3: SASL `SaslHandshake` + `SaslAuthenticate` rounds | `conn.authenticate` | `TestSASLMechanismsAuthenticate`, `TestUnauthenticatedRequestIsDisconnected` | ✅ |
| Re-authentication before the KIP-368 lifetime; failure closes, auth failure fatal | `conn.reauth`, `gate`, `reauthAt` | `TestReauthenticatesBeforeSessionExpires`, `TestExpiredSessionIsDisconnectedWithoutReauth`, `TestReauthFailureClosesConnAndIsFatal`, `TestConsumerReauthenticatesWithoutDisconnects` | ⚠️ #22 |
| Memory: records alias the fetch buffer (uncompressed); compressed records share arena chunks | `sliceSource`, `streamSource.body` | `BenchmarkDecodeRecordSet` | ✅ |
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
| Group: MEMBER_ID_REQUIRED handshake | `joinAndSync` | `TestAllThirteenAPIsAndProduceFetch`, e2e | ✅ |
| Group: Join sends subscription v1 with owned partitions | `Manager.subscription`, `wire.Subscription` | `TestConsumerProtocol`, `TestCooperativeCheckerFlagsDoubleOwnership`, `TestCooperativeRevokesOnlyWhatMoves` | ✅ |
| Group: Sync, leader assigns every member's topic (shared group IDs) | `leaderAssign`, `partitionCounts` | `TestMixedSubscriptionsAllAssigned` (cooperative and eager), `TestTopicDeletedMidStream`, `TestSingleSharedGroupTwoTopics` | ✅ |
| Group: Stable: heartbeat, Load for newly assigned partitions, route, workers | `Manager.assign` (incremental) | `TestOffsetStoreLoadAndIntervalSaves`, `TestCooperativeRevokesOnlyWhatMoves` | ✅ |
| Group: cooperative rebalance: keep processing while rejoining, revoke only what moves, second round | `Manager.Run` (`diff`, `releaseSome`, immediate rejoin), `withhold` | `TestCooperativeRevokesOnlyWhatMoves`, `TestCooperativeKeptPartitionsFlowDuringRebalance`, `TestCooperativeTwoRounds`, `TestChaos` (violations = 0) | ⚠️ #30 #31 #32 |
| Group: revoke waits for in-flight handlers, then save, `OnRevoked` (eager: everything) | `Manager.release`/`releaseSome` + `work.Pool.Revoke` | `TestRevokeWaitsForInFlightHandler`, `TestRevokeWaitsForInFlightAndCancelsContext`, `TestOffsetStoreSavesOnRevoke…` | ✅ |
| Group: leave on ctx cancel; static members skip LeaveGroup | `Manager.shutdown` → `leave` | `TestConsumeEverything…` (members = 0), `TestStaticRestartDoesNotRebalance` | ✅ |
| Assignors: cooperative-sticky (default): stickiness, minimal moves, different subscriptions | `group.CooperativeSticky` | `TestCooperativeStickyProperty`, `TestCooperativeStickyMovesOnlyWhatBalanceNeeds`, `TestCooperativeStickyDifferentSubscriptions` | ✅ |
| Assignors: range (eager fallback, `kago.Range()`) | `group.Range`, `kago.rangeAssignor` | `TestRangeAssignorTable`, `TestRangeAssignorProperty`, `TestEagerRangeStillWorks`, `TestEagerOnlyForRange` | ✅ |
| Assignors: custom, plan validated, fallback to the default | `validPlan`, `leaderAssign` | `TestCustomAssignorEndToEnd`, `TestInvalidAssignorPlanFallsBack` | ✅ (#31) |
| Assignors: mismatch fatal with a hint naming `Config.Assignor` | `wire.Fatal` hint | `TestMismatchedAssignorsRejected` | ✅ |
| Static membership; identifiers fencing | `instanceID()`, kfake static model | `TestStaticRestartDoesNotRebalance`, `TestDuplicateInstanceIDIsFenced` | ✅ |
| Self-fencing | `Manager.stable` liveness tick, `joinAndSync` | `TestZombieMemberSelfFences`, `TestChaosCoordinatorLoadingLongerThanSession` | ⚠️ #32 |
| Group: room for other protocols (`Assignor`, `membership`) | `assign.go`, `membership.go`; manager calls only `mem.Join/Heartbeat/Leave` and `opts.Assignor` | all group e2e tests | ✅ |
| Group: one owner for group state | manager goroutine; heartbeat → channel | `-race` | ✅ |
| Liveness: duration of one Handle call | `work.Pool.Stuck`, `Manager.stable` | `TestLivenessIdleOutageDoesNotLeave`, `TestLivenessStuckHandlerLeavesGroup` | ⚠️ #12 |
| Fetch: throttle (KIP-219) | `Fetcher.throttleUntil` | `TestThrottleHonoured` | ✅ |
| Fetch: skip full partitions | `Fetcher.eligible` | `TestFullQueueSkippedHotPartitionDoesNotStarveOthers` | ✅ |
| Fetch: request fields | `Fetcher.request` | `TestGoldenRequests/Fetch` | ⚠️ #3 |
| Fetch: rotate partition order | `Fetcher.eligible` | `TestRotationReachesTailPartitions` | ✅ |
| Fetch: decode, enqueue with generation, return unused bytes | `Fetcher.process` (generation per owned partition, `owned.gen`) | `TestBatchesTaggedWithGeneration`, `TestBufferedMemoryWithinBudget` | ✅ |
| Byte limits by layer: FetchMaxBytes, PartitionMaxBytes, MaxBatchBytes, MaxBufferedBytes, MaxBufferedPerPartition | `fetch.Options`, `wire.Limits`, `Budget` | `TestRotationReachesTailPartitions`, `TestFullQueueSkipped…`, `TestOversizedBatchDeliveredInPieces`, `TestBufferedMemoryWithinBudget` | ⚠️ #3 #34 |
| Fetch: per broker, not per partition | `Manager.fetchers` map by broker | `TestConnectionsScaleWithBrokersNotPartitions` | ✅ |
| Routing: `route()` + diff, position moves with the partition | `group/assign.go` `route`, `Manager.reroute` | `TestRouteTable`, `TestRerouteDiffMovesPartitionWithPosition`, `TestRerouteParksThenPlaces` | ✅ |
| Memory and fairness: FIFO byte semaphore | `fetch.Budget` | `TestBudgetFIFOAndCap`, `TestBudgetCancelRemovesWaiter` | ⚠️ #5 |
| Fencing stale batches | `Batch.Gen`, `pool.process` drops stale; revoke drains queues | `TestStaleGenerationDropped`, `TestRevokeWaitsForInFlightAndCancelsContext` | ✅ |
| Two positions; only consumed is committed | `fetch.Partition.Offset` vs `work.CommitPoint` | `TestHandlerErrorStopsRunAndSavesCompleted` | ✅ |
| Processing: worker count min(MaxWorkers, P) | `Pool.resizeLocked` | `TestWorkerCountFollowsAssignmentAndCap` | ✅ |
| Processing: time-sliced fair scheduler | `Pool.process` (Quantum 100 / 10 ms) | `TestFairnessWithFewerWorkersThanPartitions` | ✅ |
| Processing: commit point interface; committable on success (at-least-once) or handoff (at-most-once) | `work.CommitPoint`, `contiguous`, `Pool.process` | `TestStrictOrderPerPartitionInParallel`, `TestAtMostOncePeriodic` | ✅ |
| Processing: handler context cancelled on revoke, phase 2, self-fencing, RebalanceTimeout | `pstate.ctx`, `Pool.Revoke`, `Manager.shutdown`, `release` | `TestRevokeWaitsForInFlightAndCancelsContext`, `TestShutdownCancelsSlowHandlerAtDeadline`, `TestZombieMemberSelfFences`, `TestLivenessStuckHandlerLeavesGroup` | ✅ |
| Processing: two-phase shutdown within ShutdownTimeout, reserve min(1/4, 5 s) | `Manager.shutdown`, `leaveReserve` | `TestShutdownLetsInFlightHandlerFinish`, `TestShutdownCancelsSlowHandlerAtDeadline`, `TestShutdownBoundedWithStuckHandler`, `TestChaosShutdownUnderLoad` | ✅ |
| Processing: panics recovered with stack | `Pool.call`, `work.PanicError` | `TestPanicRecoveredAndErrorStopsPartition`, `TestPanicStopsRun` | ✅ |
| Processing: `RetryAttempts` (below 1 = 1; none at-most-once), `Backoff(n)`, each failure logged | `work.Pool.handle` | `TestAtMostOncePeriodic`, `TestRetryAttemptsBelowOneMeanOne`, `TestRetrySucceedsAndBackoffIsCalledPerRetry`, `TestEveryFailedTryIsLogged`, `TestRetryAttemptsAndBackoff` | ✅ |
| Processing: backoff ends on revoke, not counted by liveness | `handle` selects on the partition context; `callStart` set only inside `call` | `TestBackoffWaitEndsOnRevokeAndIsNotLiveness` | ⚠️ #25 |
| Processing: `OnHandlerError` nil stops `Run`, nil return drops, `kago.Drop` | `work.Pool.handle`/`hook`, `kago.Drop`, `OnError` → `Manager.handlerErr` | `TestHandlerErrorStopsRunAndSavesCompleted`, `TestOnHandlerErrorDropContinuesAndErrorStops`, `TestDropSkipsPoisonRecordAndLogsThroughConfigLogger` | ✅ |
| Offsets: broker store fenced by generation | `brokerStore.Save` (OffsetCommit v7) | `TestAllThirteenAPIsAndProduceFetch` (ILLEGAL_GENERATION) | ✅ |
| Offsets: custom store keeps fencing | `Save(ctx, gen, …)` | `TestOffsetStoreSavesOnRevokeAndShutdownWithGenerationFencing` | ✅ |
| Offsets: save next offset (last + 1) | `contiguous.Done` | `TestConsumeEverything…` (committed 50 after 0..49) | ✅ |
| Offsets: start position, reset on OUT_OF_RANGE + event | `Fetcher.resolveOffsets`, `OffsetReset` report | `TestOffsetOutOfRangeResets`, `TestOffsetResetAfterDeletedData`, `TestStartOffsetLatest` | ✅ |
| Offsets: Delivery × CommitMode (at-least-once / at-most-once × Periodic / Instant) | `work.Options.AtMostOnce`/`Instant`, `Pool.saveNow`, `Manager.saveInstant` | `TestInstantCommitAtLeastOnce`, `TestAtMostOncePeriodic`, `TestAtMostOnceInstantSavesBeforeHandoff`, `TestInstantSaveRetriesBeforeNextBatch`, `TestInstantSaveFatalStopsPartition`, `TestInstantSaveEndsOnRevoke`, `TestOffsetStoreLoadAndIntervalSaves` | ⚠️ #33 |
| Offsets: commits never wait on fetching or other partitions; one periodic save in flight | async `saveAsync`; Instant saves on the partition's own worker | `TestInstantCommitNeverBlocksOtherPartitions`, `TestChaosSlowHandlerAcrossRebalance` | ✅ |
| Offsets: periodic saves, skipped when idle | `Manager.saveAsync`, `changedPoints` | `TestOffsetStoreLoadAndIntervalSaves` | ✅ |
| Offsets: committed leader epoch | `brokerStore.SaveEpochs` | `TestCommitCarriesLeaderEpoch` | ✅ |
| Offsets: no manual commit API | none exported | n/a | ✅ |
| Offsets: save on revoke and shutdown, `SkipRevokeCommit` | `Manager.release` | `TestOffsetStoreSavesOnRevoke…`, `TestSkipRevokeCommit` | ✅ |
| Public API: Handler, Middleware, Record (TimestampType), Typed/JSON, Drop, Assignor/GroupMember, SASL, New/Run/Health/Events | `kago.go` | see Public symbols | ✅ |
| Health and events: Health{State, Since, Coordinator, Brokers, Parked, Missing}; lag is a metric | `kt.Health`, `status.Tracker.Health` | `TestHealthAndEventsDuringBrokerOutage`, `TestTopicCreatedAfterStart`, `TestLagIsAMetric` | ✅ |
| Usage: two topics means two consumers sharing a group ID | `Config.Topic` | `TestMixedSubscriptionsAllAssigned` | ✅ |
| Observability: metrics interface, no-op default with zero allocations | `internal/obs` (`Nop`, `Instruments`) | `TestNoopMetricsZeroAlloc`, `BenchmarkNoopMetrics` | ✅ |
| Observability: OTel names and attributes, kago.* internals, partition attribute opt-in, zero timestamps skipped | `obs.New`, `Handed`, `Manager.sample`, `setBrokerGauge`, `save`, fetcher `Operation` | `TestMetricsInstruments`, `TestLagIsAMetric`, `TestZeroTimestampsSkippedAndTimestampType` | ⚠️ #28 #29 |
| Logs: nil = `slog.Default()`, `component=kago` on every record, transitions once | `Config.defaults`, `status` | `TestLoggerDefaultsAndComponent`, `TestOutageDoesNotStormLogs` | ✅ |
| Error handling table | see below | | |
| Failure scenarios | see below | | |
| Testing strategy | see below | | |

## Config fields

| Field | Default | Where applied | Test |
| --- | --- | --- | --- |
| Brokers, GroupID, Topic (required) | n/a | `validate` | `TestConfigValidationAndDefaults`, `TestConfigReportsAllProblemsAtOnce` |
| ClientID | "kago" | `defaults` → `conn.Options.ClientID` | `TestConfigValidationAndDefaults` |
| TLS | nil = plaintext | `conn.Options.TLS` → `clientTLS` | `TestTLSAndSASLEndToEnd`, `TestTLS*` |
| SASL | nil = none | `conn.Options.SASL` → `authenticate` | `TestTLSAndSASLEndToEnd`, `TestSASLFailuresStopRun` |
| InstanceID | "" = dynamic | JoinGroup/SyncGroup/Heartbeat/OffsetCommit/LeaveGroup | `TestStaticRestartDoesNotRebalance`, `TestDuplicateInstanceIDIsFenced` |
| Assignor | nil = cooperative-sticky; `Range()` eager | `kago.assignor` → `group.Options.Assignor` | `TestCooperative*`, `TestEagerRangeStillWorks`, `TestCustomAssignorEndToEnd` |
| MaxWorkers | 0 | `work.Options.MaxWorkers` | `TestMaxWorkersCapsConcurrencyKeepsOrder` |
| StartOffset | Earliest | `ResetTimestamp` -2/-1 | `TestStartOffsetLatest` |
| Delivery | AtLeastOnce | `work.Options.AtMostOnce` | `TestAtMostOncePeriodic`, `TestAtMostOnceInstantSavesBeforeHandoff` |
| CommitMode | Periodic | `group.Options.Instant` → `work.Options.Instant` | `TestInstantCommitAtLeastOnce`, `TestInstantCommitNeverBlocksOtherPartitions` |
| CommitInterval | 5 s (Periodic) | `Manager.stable` ticker | `TestOffsetStoreLoadAndIntervalSaves` |
| SkipRevokeCommit | false | `Manager.release`/`releaseSome` | `TestSkipRevokeCommit` |
| Offsets | nil = broker store | `group.New` | `TestOffsetStore*` |
| RetryAttempts | 1 (below 1 = 1; none at-most-once) | `work.Options.RetryAttempts` | `TestRetryAttemptsBelowOneMeanOne`, `TestRetryAttemptsAndBackoff`, `TestAtMostOncePeriodic` |
| Backoff | nil = immediate | `work.Options.Backoff` | `TestRetrySucceedsAndBackoffIsCalledPerRetry` |
| OnHandlerError | nil = stop `Run` | `work.Options.OnHandlerError` | `TestOnHandlerErrorDropContinuesAndErrorStops`, `TestDropSkips…` |
| SessionTimeout | 45 s | JoinGroup, self-fencing | e2e, `TestZombieMemberSelfFences` |
| HeartbeatInterval | 3 s (below SessionTimeout) | heartbeat ticker | `TestConfigReportsAllProblemsAtOnce` |
| RebalanceTimeout | 5 m (at least SessionTimeout) | JoinGroup, revoke wait, liveness | `TestLiveness*`, `TestConfigReportsAllProblemsAtOnce` |
| ShutdownTimeout | 20 s | two-phase shutdown | `TestShutdown*`, `TestChaosShutdownUnderLoad` |
| MaxUnavailable | 2 m | `Manager.unavailable` | `TestMaxUnavailableReturnsErrUnavailable` |
| FetchMinBytes | 1 | Fetch `min_bytes` | `TestGoldenRequests/Fetch` |
| FetchMaxWait | 500 ms | Fetch `max_wait_ms` + request timeout | e2e |
| FetchMaxBytes | 50 MiB | caps `max_bytes` | `TestRotationReachesTailPartitions` (⚠️ #3) |
| PartitionMaxBytes | 1 MiB | `partition_max_bytes` | `TestFullQueueSkipped…` |
| MaxBatchBytes | 32 MiB (≤ MaxBufferedBytes) | `fetch.Options.MaxBatchBytes` → `wire.Limits` | `TestOversizedBatchDeliveredInPieces`, `TestChaosRecordLargerThanBatch`, `TestSmallBufferClampsPerPartitionDefault` |
| MaxBufferedBytes | 64 MiB | `fetch.NewBudget`; per-record limit | `TestBufferedMemoryWithinBudget`, `TestRecordLargerThanBufferIsFatalAndNamed` |
| MaxBufferedPerPartition | 4 MiB | `PerPartitionCap` | `TestFullQueueSkipped…` |
| Metrics | nil = no-op | `obs.New` in `New` | `TestMetricsInstruments`, `TestNoopMetricsZeroAlloc` |
| Logger | nil = `slog.Default()`, `component=kago` | everywhere | `TestLoggerDefaultsAndComponent` |
| Dial | net.Dialer (15 s keepalive) | `conn.Options.Dial` (TLS on top) | `TestResolvesHostOnEveryDial` |
| OnAssigned / OnRevoked | nil | `Manager.assign` / `release`/`releaseSome` (incremental, #30) | `TestCooperativeRevokesOnlyWhatMoves`, `TestRevokeWaitsForInFlightHandler` |

## Public symbols

| Symbol | File | Test |
| --- | --- | --- |
| `Handler`, `HandlerFunc`, `Middleware` | `kago.go` | `TestMiddlewareOrder` |
| `Record`, `TimestampType` (`CreateTime`, `LogAppendTime`) | `kago.go` (converted from `kt.Record`) | `TestZeroTimestampsSkippedAndTimestampType` |
| `Decoder[T]`, `DecodeFunc[T]`, `Message[T]`, `Typed`, `JSON` | `kago.go` | `TestDecodeFuncIsADecoder`, `TestTypedJSONAndDecodeError`, `BenchmarkHandlerDecode` |
| `New`, `Consumer.Run`, `Health`, `Events` | `kago.go` | whole e2e suite |
| `Drop` | `kago.go` | `TestDropSkipsPoisonRecordAndLogsThroughConfigLogger` |
| `SASL`, `SASLSession`, `Plain`, `ScramSHA256`, `ScramSHA512` | `kago.go` → `internal/kt`, `internal/sasl` | `TestTLSAndSASLEndToEnd`, `TestScram*`, `TestPlainTokenAndParse` |
| `Config`, `StartOffset`, `Delivery`, `CommitMode` | `kago.go` | `TestConfigValidationAndDefaults`, `TestAtMostOnce*`, `TestInstantCommit*` |
| `Assignor`, `GroupMember` (with `Owned`), `Range()` | `kago.go` → `internal/group` | `TestCustomAssignorEndToEnd`, `TestEagerRangeStillWorks` |
| `Metrics`, `Counter`, `Gauge`, `Histogram`, `Attrs`, `Attr`, `WithPartitionAttr` | `kago.go` → `internal/obs` | `TestMetricsInstruments`, `TestLagIsAMetric` (⚠️ #29) |
| `OffsetStore`, `Generation` | aliases of `internal/kt` | `TestOffsetStore*` |
| `Health`, `State`, `Event`, `EventKind` (+ constants) | aliases of `internal/kt` | `TestHealthAndEventsDuringBrokerOutage`, `TestTopicCreatedAfterStart` |
| `Error`, `ErrUnavailable`, sentinels (incl. `ErrSASLAuthentication`, `ErrSASLMechanism`, `ErrFencedInstanceID`, `ErrUnsupportedCodec`), `HandlerError`, `DecodeError` | `kago.go`, `internal/kt` | `TestErrorClasses`, `TestHandlerErrorStops…`, `TestMaxUnavailable…`, `TestSASLFailuresStopRun`, `TestCodecsWithoutTheirLibraryStopRun` (⚠️ #9) |
| `Codec` (`NewReader`), `RegisterCodec`, `CodecGzip/Snappy/LZ4/Zstd` | `kago.go` → `wire.RegisterCodec` | `TestRegisterCodecReplacesBuiltin`, `TestDecodeRecordSetUnsupportedCodecAndMagic` (⚠️ #9 #27) |
| Producer (planned): consumer and producer share only value types and transport | no producer; the consumer never imports one; `Record`, `Header`, `TopicPartition`, `Error` live in `internal/kt` | n/a | ✅ |

## Error table rows

| Class | Codes | Implementation | Test |
| --- | --- | --- | --- |
| Network | EOF, reset, timeout, `ErrConnClosed` (incl. TLS failures, #19) | coordinator: `coordinator.do` invalidates → rediscover; fetcher: `Fetcher.lost` hands everything back → `cluster.Invalidate` | `TestBrokerKillHandsBackEverything`, `TestWholeClusterRestart…`, `TestPlaintextClientAgainstTLSBrokerNeverConnects`, `TestStartupEmitsNoFalseBrokerDown` |
| Routing | 6, 5, 3, 74, 75 | `wire.ClassRouting` → `HandBack` → refresh → `reroute` | `TestLeaderMoveHandsBackWithPosition`, `TestLeaderCrashRecovery…` |
| Offset | 1 | `Fetcher.process` → `resolveOffsets`, warning + `OffsetReset` event | `TestOffsetOutOfRangeResets` |
| Coordinator | 15, 16; 14 retried on the same broker | `coordinator.do` invalidates on 15/16; heartbeat ignores 14; join backs off | `TestCoordinatorFailoverNoRebalance`, `TestCoordinatorMoveLoads` |
| Membership | 27, 22, 25, 79 | `onHeartbeat` → `errRejoin`; 25 clears member ID; 79 rejoins with the returned ID | `TestTwoMembers…`, `TestAllThirteenAPIs…` |
| Fatal | 29, 30, 58, 33, 24, 23 (hint names `Config.Assignor`), 26 (hint names broker bounds), 82 (`ErrFencedInstanceID`), 35, 2, CRC (+ 34, #24) | `wire.Fatal` → `*kt.Error` → `Run` returns it | `TestUnsupportedVersionIsFatal`, `TestCorruptBatchIsFatal`, `TestErrorClasses`, `TestSASLFailuresAreFatal`, `TestSASLFailuresStopRun`, `TestMismatchedAssignorsRejected`, `TestInvalidSessionTimeoutHint`, `TestDuplicateInstanceIDIsFenced` |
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
| A member is cut off from its coordinator: self-fencing | `stable` liveness tick; `joinAndSync` (#32) | `TestZombieMemberSelfFences`, `TestChaos` (crash consumer) |
| Topic missing or deleted: Degraded, `Health().Missing`, `TopicMissing`, keeps checking | `checkMissing`, `status.SetMissingTopics` | `TestTopicCreatedAfterStart`, `TestTopicDeletedMidStream` |
| Advertised address unreachable: reported once | `cluster.Options.OnUnreachable` | `TestAdvertisedListenerUnreachableIsReported` |
| A batch decompresses to more than MaxBatchBytes: delivered in pieces, not an error | `DecodeRecords` + refetch | `TestOversizedBatchDeliveredInPieces`, `TestStreamDeliversOversizedBatchInPieces` |
| Fatal errors returned | `Run` | `TestUnsupportedVersionIsFatal`, `TestCorruptBatchIsFatal` |
| Unclean leader election (known gap) | reset policy only | `TestOffsetOutOfRangeResets` (reset path) |
| Stale seeds (operational note) | n/a | n/a |

## Testing strategy bullets

| Bullet | Tests | Status |
| --- | --- | --- |
| Codec golden bytes + round trips (incl. flexible primitives; captured codec batches) | `TestGoldenRequests`, `TestRequestFrame`, `TestResponseRoundTrips`, `TestFlexiblePrimitives*` | ⚠️ #14 #18 |
| Fuzzing | `FuzzDecoder`, `FuzzRecordSet`, `FuzzFlexible`, `FuzzStreamDecoder` (20 s each, no failures) | ⚠️ #15 |
| Streaming decompression: pieces through refetches, no loss or repeat; record over `MaxBufferedBytes` names it; bomb within memory | `TestStreamDeliversOversizedBatchInPieces`, `TestOversizedBatchDeliveredInPieces`, `TestStreamRecordTooLarge`, `TestRecordLargerThanBufferIsFatalAndNamed`, `TestStreamBombStaysWithinMemory` | ✅ |
| Connection (net.Pipe) | `internal/conn/conn_test.go` (all six cases); backoff reset in `TestBrokerBackoffResetsAfterSuccessfulRedial` | ✅ |
| Connection: TLS against a test CA, per-broker names, client certs | `internal/conn/tls_test.go`, CA in `internal/kfake/certs.go` (in memory) | ✅ |
| Connection: SASL PLAIN, SCRAM-SHA-256/512 vs the fake cluster, bad credentials, re-auth | `internal/conn/sasl_test.go`, `internal/sasl/sasl_test.go` (RFC 5802/7677 vectors), `security_test.go` | ✅ |
| Fake cluster: 13 APIs, several brokers, static and cooperative semantics, TLS, SASL, fault injection, every codec | `internal/kfake` (`Violations`, `Protocol`, `BatchOpts.Codec/NoTimestamp/LogAppendTime`) + `kfake_test.go` | ✅ (#35) |
| Routing | `TestRouteTable`, `TestRerouteDiff…`, `TestRerouteParksThenPlaces` | ✅ |
| Group: cooperative-sticky keeps owners and moves only what balance needs; different topics in one group; eager range; static restart; duplicate instance IDs; self-fencing; mismatched assignors | `TestCooperative*`, `TestMixedSubscriptionsAllAssigned`, `TestEagerRangeStillWorks`, `TestStaticRestartDoesNotRebalance`, `TestDuplicateInstanceIDIsFenced`, `TestZombieMemberSelfFences`, `TestMismatchedAssignorsRejected`, `TestRangeAssignor*` | ✅ |
| Delivery and commits: both deliveries × both modes; a stuck partition never delays others' commits; SkipRevokeCommit; stale-generation saves | `TestInstantCommit*`, `TestAtMostOnce*`, `TestSkipRevokeCommit`, `TestOffsetStoreSavesOnRevokeAndShutdownWithGenerationFencing` | ✅ |
| Observability: no-op metrics allocate nothing; instruments; logs | `TestNoopMetricsZeroAlloc`, `BenchmarkNoopMetrics`, `TestMetricsInstruments`, `TestLoggerDefaultsAndComponent` | ✅ |
| Chaos: faults, cooperative rebalancing, two topics sharing a group | `TestChaos` (4 consumers, topics a and b in one group), `TestChaos*` targeted | ✅ |
| Processing | `internal/work/pool_test.go` (incl. retries, backoff, hook, logging), `TestRetryAttemptsAndBackoff`, `TestDropSkips…`, `TestHandlerErrorStops…` | ✅ |
| Prefetch | `TestBufferedMemoryWithinBudget`, `TestFullQueueSkipped…`, `TestThrottleHonoured` | ✅ |
| OffsetStore | `TestOffsetStoreLoadAndIntervalSaves`, `TestOffsetStoreSavesOnRevoke…`, `TestSkipRevokeCommit` | ✅ |
| Visibility | `TestHealthAndEvents…`, `TestMaxUnavailable…`, `TestEventsUnreadNeverBlock`, `TestFullBufferNeverBlocksAndReportsDrops` | ✅ |
| Liveness | `TestLivenessIdleOutageDoesNotLeave`, `TestLivenessStuckHandlerLeavesGroup` | ✅ |
| End-to-end on the fake cluster | `TestConsumeEverything…`, `TestTwoMembers…`, `TestLeaderCrash…`, `TestCoordinatorFailover…`, `TestWholeClusterRestart…` | ✅ |
| Real brokers 2.4, 3.9, 4.0, latest 4.x, plaintext and SASL_SSL; shared group across two topics | `integration/` `TestSingle*` (incl. `TestSingleSharedGroupTwoTopics`), `TestThree*`, `TestSASLSSL*`; `make integration-matrix` | ⚠️ #17 written, not run |
| Benchmarks | `BenchmarkDecodeRecordSet`, `BenchmarkHandlerDecode`, `BenchmarkEndToEnd`, `BenchmarkNoopMetrics` | ✅ |
| Always on: `-race`, `go vet`, goroutine check | Makefile `test`; `goroutineCheck` in two e2e tests | ✅ |

## Milestones (rev 94 "This version")

| Item | Status |
| --- | --- |
| 1. Topic-centric API: `Config.Topic` | ✅ (`kago-tail` one topic, #36) |
| 2. Cooperative-sticky default, subscription with owned partitions; eager range kept | ✅ (#30 #31 #32) |
| 3. Streaming decompression with refetch past `MaxBatchBytes`; error only for one record over `MaxBufferedBytes` | ✅ (#27 #34) |
| 4. Delivery and CommitMode | ✅ (#33) |
| 5. Observability: metrics interface, lag out of `Health`, `component=kago`, `slog.Default()` | ✅ (#28 #29) |
| 6. Records: `TimestampType`, zero time for missing timestamps | ✅ |
| 7. LZ4, Snappy, Zstd through their libraries | ❌ expected gap (#18) |
| 8. Floor 2.4 and the broker matrix | ⚠️ written, not run (#17) |

Earlier milestones (rev 45, rev 81, the merged overnight review) remain
covered by the rows above; `DRAFT-REVIEW.md` keeps the overnight review as
history. The demo CLIs `kago-meta` and `kago-tail` are smoke-tested against
kfake.
