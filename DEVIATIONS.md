# Deviations from the design doc (rev 136, version 96)

Each entry gives the doc section, what the doc says, what the code does, and
why. Entries marked **doc should change** or **doc decision** need a decision
before the next iteration; the rest record how the code reads the doc.
Numbers are stable across iterations; gaps are resolved entries.

**Resolved by rev 94 and this build:**
- old 1 (no public assignor): `Config.Assignor`, `Assignor`, `GroupMember`
  with `Owned`, `kago.Range()`.
- old 2 (leader knows only its own topics): the leader looks up every
  member's topics; `TestMixedSubscriptionsAllAssigned` (eager and
  cooperative), `TestSingleSharedGroupTwoTopics`.
- old 4 (memory bound soft by one batch): the doc now says the overshoot is
  at most one response.
- old 8 (`Event.Broker`): in the doc.
- rev-81 draft R4 (fatal "batch exceeds limit"): replaced by streaming
  decompression (entry 34; the `Codec` shape is in the doc since version 96).
- draft S2 (`Health.Lag`, `TotalLag`, `BufferedBytes`): removed from `Health`;
  lag and buffered bytes are metrics.

**Resolved by version 95 (doc rev 116):**
- 28, first half (`kago.record.age`): dropped. Handler time is the only
  per-record instrument, and the doc no longer mentions zero timestamps in
  metrics. The rest of entry 28 stands.

**Resolved by version 96 (doc rev 136):**
- 18 (Snappy, LZ4 and Zstd not decoded): all four codecs are built in,
  through `klauspost/compress` and `pierrec/lz4`.
- 27 (`Codec` shape): the doc now gives the interface, the concurrency rule
  and the `Close` rule, and the code follows it.

## 3. Fetch `max_bytes` is the budget reservation, not `FetchMaxBytes` (doc should change)

- **Section:** Fetch pipeline, fetcher loop step 3.
- **Doc says:** `max_bytes = FetchMaxBytes`.
- **Code does:** sends min(`FetchMaxBytes`, eligible partitions ×
  `PartitionMaxBytes`, bytes granted by the budget).
- **Why:** otherwise a broker could legally return up to 50 MiB more than the
  budget holds, and the `MaxBufferedBytes` bound would not hold.

## 5. Budget bytes return when a batch reaches a worker

- **Section:** Fetch pipeline, memory and fairness table.
- **Doc says:** bytes return "when their records are handed to a handler".
- **Code does:** releases a batch's bytes when a worker takes the batch off
  the queue, which is before every record in it has been handed out.
- **Why:** per-batch accounting is O(1). The gap is at most one batch per
  worker.

## 6. Connection internals: a slice FIFO plus a semaphore, and encoding happens in the caller

- **Section:** Network layer, Structure.
- **Doc says:** `inflight chan *call` is both the FIFO and the semaphore, and
  the writer loop encodes.
- **Code does:** a mutex-guarded slice FIFO plus a separate semaphore channel.
  The caller encodes into a pooled buffer; the writer only writes.
- **Why:** the reader has to peek the head call's deadline to set the read
  deadline, which a channel can't do. Encoding in callers parallelises it.
  Behaviour (ordering, backpressure, desync detection) is unchanged.
- **Iteration 2 adds:** a `sync.RWMutex` gate. Requests hold it shared; a
  KIP-368 re-authentication takes it exclusively (see entry 22). The doc's
  `Conn` sketch has no such field.

## 7. Helper goroutines on top of the fixed goroutine count

- **Section:** Architecture overview.
- **Doc says:** a fixed cost of 14 goroutines on 3 brokers, plus workers.
- **Code does:** that holds for long-lived goroutines. Short-lived helpers come
  on top: one per interruptible fetch step, one per async offset save, and one
  per `Revoke`/`WaitIdle` watcher. Version 95 adds up to GOMAXPROCS-1 decode
  goroutines while a response with several partitions is decoded; the doc
  mentions these, but not the others.
- **Why:** this lets a fetcher abandon a long poll as soon as a partition is
  moved or revoked. The doc's count could say "long-lived".

## 9. Public symbols the doc does not list (doc should change)

- **Section:** Public API.
- **Code adds:**
  - `TopicPartition`, `Header`, `Generation`; the `State` and `EventKind`
    constants; `CreateTime`/`LogAppendTime` (values of the doc's
    `TimestampType`); `AtLeastOnce`/`AtMostOnce` and `Periodic`/`Instant`
    (values of `Delivery` and `CommitMode`, with `String` methods).
  - Sentinels `ErrTopicAuthorization`, `ErrGroupAuthorization`,
    `ErrInvalidGroupID`, `ErrUnsupportedVersion`, `ErrCorruptMessage`,
    `ErrSASLAuthentication`, `ErrSASLMechanism`, `ErrFencedInstanceID` (named
    by the doc's error table) and `ErrUnsupportedCodec`.
  - `HandlerError` (wraps a handler failure with partition and offset) and
    `DecodeError` (wraps a `Decoder` failure).
  - The codec ID constants `CodecGzip`, `CodecSnappy`, `CodecLZ4`,
    `CodecZstd`: the doc names them in `RegisterCodec`'s comment but does not
    declare them. (`Codec` and `RegisterCodec` are in the doc since
    version 96.)
  - `Range()` is in the doc; `WithPartitionAttr` is new (entry 29).
- **Why:** each is needed to use the listed API (types it references, errors
  it returns, `errors.Is` targets) or to deliver a doc promise.

## 11. What exactly "Unavailable" means

- **Section:** Failure scenarios / Public API ("once nothing could be fetched
  for `MaxUnavailable`").
- **Code does:** `Health.State` is Unavailable when either:
  - the member has no assignment and the coordinator is unreachable, or
  - every owned partition is parked or sits on an unreachable broker.

  `Run` returns `ErrUnavailable` once the state has stayed Unavailable for
  `MaxUnavailable`. A member that owns zero partitions but reaches the
  coordinator counts as available.
- **Why:** the doc's wording is informal; this is the testable reading.

## 12. A stuck handler: leave, wait, rejoin as a new member

- **Section:** Liveness versus progress.
- **Doc says:** the member "leaves the group on purpose".
- **Code does (version 95):**
  - At `RebalanceTimeout`, kago cancels the call's context (cause wraps
    `context.DeadlineExceeded`) and emits `HandlerTimeout`. The error goes
    through retries and `OnHandlerError`, and membership is kept. This is the
    doc's own behaviour now.
  - The leave path below runs only if the call still runs `SessionTimeout`
    later: kago saves commit points (only completed records), sends
    `LeaveGroup` and then waits for the stuck call to return, because a
    goroutine can't be killed. Only then does it rejoin with a fresh member ID.
  - The same path runs when a revoke times out waiting for a handler.
- **Why:** rejoining while the old call still runs could put two handlers on
  one partition and break ordering.

## 13. A silently recovered coordinator connection emits no `CoordinatorLost`

- **Section:** Failure scenarios, the coordinator crashes.
- **Code does:** if the coordinator connection is already dead when the next
  heartbeat starts, the client re-discovers the coordinator first, and no
  request fails. When rediscovery succeeds that way, no `CoordinatorLost` event
  is emitted. A heartbeat or commit that fails (connection error,
  `NOT_COORDINATOR`) always emits it.
- **Why:** nothing was unavailable from the application's point of view.

## 14. Golden request fixtures are hand-built; golden batches are captured

- **Section:** Testing, codec ("golden-byte tests for every request; ...
  golden gzip, Snappy (xerial), LZ4 and Zstd batches from the Java and
  librdkafka producers").
- **Code does:** request fixtures are built field by field from the protocol
  guide's layouts in an encoder-independent helper (`internal/wire/wire_test.go`).
  The golden batches are real: `internal/wire/testdata/golden/` holds the raw
  record sets that the Java console producer (kafka-clients 4.4) and
  librdkafka 2.16 wrote in each codec, fetched from Kafka 4.0
  (`TestGoldenProducerBatches`; re-capture with the integration test
  `TestCaptureGolden`, which needs `KAGO_CAPTURE_GOLDEN=1` and the bench image).
- **Why:** request bytes would need a packet capture of another client; the
  hand-built layouts are independent of kago's encoder, which is what the
  test needs. The SASL requests are covered the same way, and the SCRAM
  implementation is checked byte for byte against the RFC 5802 (SHA-1) and
  RFC 7677 (SHA-256) example exchanges, client and server side.

## 15. The fuzz target checks for panics; the allocation bound is a unit test

- **Section:** Testing, fuzzing ("never an allocation larger than the input").
- **Code does:** the fuzz targets assert no panic and sane results. The
  allocation bound is enforced structurally (every array length is checked
  against the remaining bytes before `make`) and proven by
  `TestArrayLenRejectsHugeCount` with `runtime.MemStats`.
- **Why:** measuring allocation per fuzz input stops the world and slows
  fuzzing by orders of magnitude. `FuzzFlexible` also asserts no decoded
  field is longer than its input. `FuzzStreamDecoder` (new) checks arbitrary
  bytes under tiny limits, and that a valid batch read in pieces under any
  `MaxBatchBytes` yields exactly the records of one full read; the
  decompression-bomb memory bound is `TestStreamBombStaysWithinMemory`.
- **Version 96:** `FuzzCodecs` feeds arbitrary bytes, seeded with the golden
  batches, to each codec reader and the record decoder. A codec reader cannot
  meet "no allocation larger than the input" literally: a valid stream needs
  its decode window (Zstd up to the 32 MiB cap, LZ4 up to 4 MiB blocks) or, for
  a raw Snappy block, its declared length. Those are bounded instead: Zstd by
  the window cap (`TestZstdWindowOverCapIsCorrupt`), Snappy by entry 37.

## 16. Backoff jitter has a floor

- **Section:** Network layer ("full jitter from 100 ms up to 10 s").
- **Code does:** draws uniformly from [Min/2, cap] instead of [0, cap].
- **Why:** a zero delay turns a retry loop into a spin.

## 17. Real-broker tests: first run on 2026-12-10

- **Section:** Testing, real brokers; Protocol layer, broker matrix.
- **Code does:** `integration/` (`//go:build integration`) with the doc's
  cases plus `TestSingleSharedGroupTwoTopics` (two topics sharing a group).
  The broker matrix is `make integration-matrix`:
  - `integration-2.4`: `docker-compose.2.4.yml`, Confluent Platform 5.4.10
    images (Apache Kafka 2.4.1 with ZooKeeper), because the `apache/kafka`
    images start at 3.7. Their tools live in `/usr/bin` without `.sh`, and
    the 2.4 console producer still takes `--broker-list`;
    `KAGO_LEGACY_TOOLS=1` switches the test helper. Single-broker tests only.
  - `integration-3.9`, `integration-4.0`, `integration-4.4`: the single- and
    three-broker suites with `KAFKA_IMAGE=apache/kafka:3.9.1`, `4.0.0` and
    `4.4.0` (the latest 4.x release, 2026-10-22).
  - `integration-sasl` (4.0) as before.
- **Run:** `scripts/real-tests.sh` (the same steps as `make
  integration-matrix`, plus the unit suite) on macOS arm64, Go 1.27.5, Docker
  on OrbStack. 2026-12-10, log `test-results/real-20261210-222448.log`:
  unit, 2.4, 3.9, 4.0, 4.4 and sasl all pass, 39 tests, none skipped. The 2.4
  images are amd64-only and run under emulation (`platform: linux/amd64`).
  Every consumption scenario delivered every record on every version.
- **Fixed on the way, all in the tests or their setup, none in kago:**
  - The SASL compose file follows the `apache/kafka` image's keystore layout
    (`/etc/kafka/secrets`, password files, `KAFKA_OPTS`).
  - The kill tests use `docker kill`. `docker stop` is a controlled shutdown
    that moves leaders first, so no BrokerDown is due. A graceful case,
    `TestThreeStopLeaderGracefully`, was added.
  - Three test bugs: a self-deadlock on the sink's lock in
    `TestSingleResumeFromSavedOffsets`; subtest names with `/` used as topic
    names; and the 2.4 tools, which refuse `--if-not-exists` with
    `--bootstrap-server` and live outside `/opt/kafka/bin`.
  - `TestThreeBrokerReturns` waits for all three brokers before it creates
    its topic. Earlier tests restart brokers only at cleanup, so broker 3
    could lead none of the topic's partitions. Killing it then rightly
    reported nothing; see the open BrokerDown-semantics question.
- **Seen, not failing:** on a fresh group, JoinGroup gets NOT_COORDINATOR
  2–3 times while `__consumer_offsets` is created. Each time kago logs "group
  coordinator lost" and flips Health for a moment (the open startup-noise
  question).

## 19. TLS failures are retriable, not fatal (doc should change)

- **Section:** Network layer, handshake; Error handling table.
- **Doc says:** nothing about how a failed TLS handshake is classified.
- **Code does:** a TLS failure (untrusted CA, certificate for another host,
  plaintext client against a TLS listener) closes the connection with
  `ErrConnClosed`, the Network class: kago retries with backoff, `Health()` and
  `Events()` report the broker down, and `Run` returns `ErrUnavailable` after
  `MaxUnavailable` (`TestPlaintextClientAgainstTLSBrokerNeverConnects`).
- **Why:** a TLS error can be transient (a broker mid-restart, a certificate
  being rotated), and the Network row of the error table already covers
  connection failures. The doc could instead make certificate-verification
  failures fatal so a misconfiguration fails fast; that needs a decision.

## 20. An explicit `tls.Config.ServerName` is kept for every broker (doc should change)

- **Section:** Network layer, handshake step 1.
- **Doc says:** the expected server name is set per broker host on each dial.
- **Code does:** exactly that when `ServerName` is empty (the usual case). If
  the caller sets `ServerName`, it is used for every broker. The caller's
  `tls.Config` is cloned, never modified.
- **Why:** some deployments put all brokers behind one certificate name (an
  SNI proxy, a private load balancer). The doc should say an explicit
  `ServerName` wins.

## 21. SASL pins are checked only when SASL is configured

- **Section:** Network layer, handshake step 2; Protocol layer, pinned versions.
- **Doc says:** a broker that lacks a pinned version is rejected at
  `ApiVersions`.
- **Code does:** the `SaslHandshake` and `SaslAuthenticate` pins are checked
  only when `Config.SASL` is set.
- **Why:** without SASL they are never sent, so rejecting a broker for them
  would be a false incompatibility.

## 22. Precise re-authentication rule

- **Section:** Network layer, re-authentication.
- **Doc says:** the connection re-authenticates between requests before the
  KIP-368 session lifetime runs out.
- **Code does:** after a successful exchange that returned a lifetime, the
  connection marks itself due at 85% of it. The next request on it first takes
  the gate exclusively, waits for every in-flight request to finish, runs
  `SaslHandshake` + `SaslAuthenticate` again, then proceeds. An idle connection
  therefore re-authenticates on its next request; the fake broker, like a real
  one, only disconnects an expired session when a non-SASL request arrives.
  A failed re-authentication closes the connection and returns the fatal
  error.
- **Why:** waiting for in-flight requests keeps the SASL exchange from
  interleaving with other responses. No doc decision needed; this records the
  exact rule.

## 23. SCRAM details the doc does not specify

- **Section:** Public API, SASL; Network layer.
- **Code does:** the SCRAM client rejects a server iteration count below 4096
  (Kafka's own floor), requires the server nonce to extend the client nonce,
  rejects mandatory extensions, and verifies the server signature before
  reporting success. Usernames are escaped per RFC 5802; no SASLprep
  normalization is applied, so non-ASCII credentials must already be in their
  normalized form.
- **Why:** these are the RFC's and Kafka's rules. SASLprep needs Unicode
  tables beyond the standard library.

## 24. `ILLEGAL_SASL_STATE` (34) is classified fatal (doc should change)

- **Section:** Error handling table, Fatal row.
- **Doc says:** the Fatal row lists 29, 30, 58, 33, 24, 35, 2 and CRC mismatch.
- **Code does:** also treats `ILLEGAL_SASL_STATE` (34) as fatal.
- **Why:** it means the SASL exchange itself went wrong; retrying with the same
  mechanism cannot help. The doc's table should list it.

## 25. A backoff wait holds its worker (doc should mention)

- **Section:** Processing model, handler errors and worker count.
- **Doc says:** a failed `Handle` waits `Backoff(n)` before retry n; when
  workers are capped, a worker gives up a partition after a quantum.
- **Code does:** the retry loop, including its backoff waits, runs inside the
  worker's turn, so while a partition backs off its worker is not available to
  other partitions. With the default (one worker per partition) nothing else
  waits. The wait ends at once on revoke or shutdown and is not counted by the
  liveness clock (`TestBackoffWaitEndsOnRevokeAndIsNotLiveness`).
- **Why:** releasing the worker mid-record would need a timer-driven re-queue
  of a half-finished record. With `MaxWorkers` set, a long `Backoff` should be
  sized with this in mind; the doc should say so.

## 26. Packages the doc's table does not list (doc should change)

- **Section:** Architecture overview, package table.
- **Doc lists:** `kago`, `internal/work`, `group`, `fetch`, `cluster`,
  `conn`, `wire`, and the CLIs.
- **Code adds:** `internal/sasl` (PLAIN and SCRAM, plus the SCRAM server the
  fake cluster needs; the doc puts SASL under `internal/conn`, which runs the
  handshake), `internal/obs` (the metrics interface, no-op default and
  instruments), `internal/status` (health and events), `internal/kt` (value
  types shared with the public package), `internal/backoff` and
  `internal/kfake` (tests only). None starts goroutines of its own except
  `kfake`.
- **Version 96:** `internal/codectest` (tests and the fake cluster only)
  compresses record sets the way producers do, in every codec and both
  Snappy framings. kago itself never compresses.

## 28. Which operations `messaging.client.operation.duration` covers (doc should say)

- **Section:** Observability, metrics.
- **Resolved in version 95:** the `kago.record.age` histogram is dropped, and
  the doc's zero-timestamp rule is gone.
- **Still open:** the doc names
  `messaging.client.operation.duration` without saying which operations: kago
  records each Fetch round trip with `messaging.operation.name=fetch`; offset
  saves go to `kago.commit.duration`. Names follow OTel semconv v1.27.0.
- **Doc should say:** which operations the duration covers.

## 29. How the partition attribute is opted into (doc decision)

- **Section:** Observability, cardinality.
- **Doc says:** the partition attribute is opt-in; `Config` has only
  `Metrics`.
- **Code does:** `kago.WithPartitionAttr(m)` wraps a `Metrics` so
  per-partition instruments carry `messaging.destination.partition.id`
  (internally an optional `PartitionAttr() bool` method). Without it,
  `kago.consumer.lag` is one gauge: the sum over the consumer's partitions.
  Lag and `kago.buffer.bytes` are sampled every second.
- **Decision needed:** confirm the opt-in mechanism.

## 30. `OnAssigned` and `OnRevoked` are incremental (doc should say)

- **Section:** Consumer group protocol, Rebalance; Config.
- **Doc says:** revoking a partition ends with `OnRevoked`; it does not say
  what the callbacks receive under cooperative rebalancing.
- **Code does:** like the Java client's cooperative callbacks, `OnAssigned`
  gets only newly added partitions and `OnRevoked` only the ones given up; a
  partition that stays is reported in neither. Eager range reports
  everything. A `Rebalanced` event carries the full owned set after each join.

## 31. Which assignors run cooperatively (doc decision)

- **Section:** Consumer group protocol (membership "runs eager or cooperative
  depending on the assignor"); Public API, `Assignor`.
- **Code does:** only `kago.Range()` runs the eager protocol; the default and
  every custom `Assignor` run cooperatively. The leader applies the protocol
  generically after the assignor: a partition a member other than its new
  owner still claims (subscription v1 owned partitions) is withheld for the
  round (`group.withhold`), so a custom assignor can never cause double
  ownership. An invalid plan falls back to cooperative-sticky (range for an
  eager group).
- **Decision needed:** whether a custom assignor should be able to ask for the
  eager protocol (for example an optional `Eager() bool` method, which the
  internal `Range` already has).

## 32. Self-fencing also covers a slow cooperative rejoin

- **Section:** Failure scenarios, a member is cut off from its coordinator.
- **Doc says:** no successful heartbeat for `SessionTimeout` means the member
  fences itself.
- **Code does:** the same rule while rejoining: a cooperative member keeps
  processing during JoinGroup/SyncGroup, so if a rejoin has not completed
  within `SessionTimeout` of the last successful heartbeat or join, it emits
  `MembershipLost`, releases everything without committing and rejoins as a
  new member. A completed JoinGroup counts as contact.
- **Why:** without it a member that cannot reach its coordinator during a
  rebalance would keep processing as a zombie.

## 33. Instant commit failures and the periodic ticker

- **Section:** Offsets and delivery semantics.
- **Doc says:** Instant saves after each batch (at-least-once) or before
  handing out a batch (at-most-once), blocking only that partition's worker.
- **Code does:** a failed Instant save is retried on that partition's worker
  with the shared backoff until it succeeds, the partition is revoked, or the
  error is fatal (then `Run` returns it); the first failure warns, later ones
  log at debug. The `CommitInterval` ticker is off in Instant mode; revoke and
  shutdown still save. A save during a rebalance gets `ILLEGAL_GENERATION` and
  succeeds once the partition's new generation is known (cooperative members
  keep it).

## 34. Size accounting details for `MaxBatchBytes`

- **Section:** RecordBatch decoding; Fetch byte limits table.
- **Code does:** `MaxBatchBytes` counts each record's encoded length (the
  length prefix's value), across all batches of one partition in one
  response; one record is always delivered even if larger. A kept record
  larger than `MaxBufferedBytes` is the only decoding error
  (`ErrRecordTooLarge`, message names `MaxBufferedBytes`), checked from the
  length prefix before anything is allocated. Records of an uncompressed batch
  alias the fetch buffer, so the budget is charged the whole batch. The
  default is 32 MiB, clamped to `MaxBufferedBytes` when that is smaller, as
  `MaxBufferedPerPartition` is.

## 35. The fake cluster checks cooperative ownership

- **Section:** Testing, fake cluster ("a coordinator with ... cooperative
  semantics").
- **Code does:** kfake carries subscription and assignment bytes like a real
  coordinator (the cooperative protocol is client-side) and additionally
  records a violation whenever a generation's assignment gives a partition to
  one member while another member's subscription still claims it, or assigns
  it twice (`Cluster.Violations`, `Cluster.Protocol`). `TestChaos` and the
  cooperative tests assert none. Unlike a real broker, any JoinGroup from a
  known member starts a rebalance, even with unchanged metadata; kago only
  rejoins when it must, so this changes nothing observable.

## 36. `kago-tail` takes exactly one topic

- **Section:** Demo CLIs.
- **Code does:** `kago-tail [flags] topic`, following `Config.Topic`; it
  logs to a discard logger unless `-v`.

## 37. Raw Snappy blocks are accepted, and decoded a block at a time

- **Section:** Protocol layer, RecordBatch decoding, item 6 ("Snappy in
  Kafka's xerial framing"); item 7 (streamed, never inflated whole).
- **Code does:** a records section that starts with the xerial magic is read
  block by block (each block at most what the producer framed, 32 KiB from
  the Java producer). Any other Snappy section is taken as one raw Snappy
  block, which is what librdkafka writes (its golden batch has no xerial
  header). Each block is decoded whole into a pooled buffer, then streamed to
  the record decoder; a block whose declared length is more than 22 times its
  size plus 32 bytes (more than Snappy can encode) is a corrupt batch before
  anything is allocated (`TestSnappyDeclaredLengthOverRatioIsCorrupt`).
- **Why:** Snappy's block format has no streaming decoder: a block is the
  smallest unit. Without raw blocks, every librdkafka (confluent-kafka-go,
  kcat, rdkafka-based) Snappy producer would fail.
- **Not counted:** the block buffer is scratch, like a Zstd or LZ4 window,
  and is not counted against `MaxBufferedBytes`; the records decoded from it
  are. It is at most one batch's records section (librdkafka's `batch.size`,
  1 MB by default), and never more than 22 times the fetched bytes. Buffers
  over 1 MiB are not pooled.
- **Doc should say:** both framings, and that a raw block decodes whole.

## Progress note

Version 96: all five "This version" items of doc rev 136 are implemented.
gzip, Snappy (xerial and raw), LZ4 and Zstd are built in, and the golden
batches come from real producers.
