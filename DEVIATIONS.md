# Deviations from the design doc (rev 81)

Each entry gives the doc section, what the doc says, what the code does, and why.
Entries marked **doc should change** need a doc decision before the next
iteration. Entries 1–17 come from iteration 1 (rev 45); the user has not decided
them yet, so they are kept unless rev 81 changed their section. Entries 18–25
are new in iteration 2.

**Resolved by rev 81:** the old entry 10 (`Retry` middleware semantics) is gone,
because rev 81 removed `Retry`; retries are now `Config.RetryAttempts`,
`Backoff` and `OnHandlerError`, implemented as the doc describes.

## 1. Partition assignment is not user-replaceable (doc should change)

- **Section:** Summary and scope.
- **Doc says:** users can replace "partition assignment" along with offset
  storage, decoding, codecs and connections.
- **Code does:** the `Assignor` interface now has exactly the doc's shape
  (`Name()`, `Assign(members, partitions map[string][]int32)
  map[string][]TopicPartition`, `internal/group/assign.go`), but rev 81's
  Public API still exposes no hook to supply one.
- **Why:** the doc's Public API section defines no assignor field, and the
  per-member metadata problem (entry 2) would need solving first. Either add a
  `Config.Assignor` or drop "partition assignment" from the summary.

## 2. The group leader only knows partition counts for its own topics (doc should change)

- **Section:** Consumer group protocol, Sync step.
- **Doc says:** the leader runs the assignor over every member's subscription.
- **Code does:** the leader's metadata covers only `Config.Topics`. If members
  of one group subscribe different topics, the leader assigns nothing for
  topics it does not subscribe to.
- **Why:** keeps metadata scoped to the consumer's own topics. The fix is to
  refresh metadata for the union of subscribed topics before assigning; note
  it in the doc as a limitation or add it.

## 3. Fetch `max_bytes` is the budget reservation, not `FetchMaxBytes` (doc should change)

- **Section:** Fetch pipeline, fetcher loop step 3.
- **Doc says:** `max_bytes = FetchMaxBytes`.
- **Code does:** sends min(`FetchMaxBytes`, eligible partitions ×
  `PartitionMaxBytes`, bytes granted by the budget).
- **Why:** otherwise a broker could legally return up to 50 MiB more than the
  budget holds, and the `MaxBufferedBytes` bound would not hold.

## 4. The memory bound is soft by one batch per response (doc should change)

- **Section:** Fetch pipeline, memory and fairness.
- **Doc says:** memory is "bounded by `MaxBufferedBytes`".
- **Code does:** reserves before the request and counts what actually arrived
  afterwards. Kafka always returns the first batch even when it exceeds the
  limit, and gzip batches are counted at their decompressed size, so the
  overshoot is charged to the budget after the fact (`Budget.Force`).
- **Why:** the overshoot can't be known before the response arrives. Usage
  returns under the cap once workers drain. The doc should say "bounded by
  `MaxBufferedBytes` plus at most one oversized batch per fetcher".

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
  per `Revoke`/`WaitIdle` watcher.
- **Why:** this lets a fetcher abandon a long poll as soon as a partition is
  moved or revoked. The doc's count could say "long-lived".

## 8. `Event` has an extra `Broker` field (doc should change)

- **Section:** Public API, Health and events.
- **Code does:** `Event.Broker int32` holds the node ID for `BrokerDown` and
  `BrokerUp`, and -1 otherwise.
- **Why:** without it, a `BrokerUp` event can't say which broker returned.

## 9. Public symbols the doc does not list (doc should change)

- **Section:** Public API.
- **Code adds:**
  - `TopicPartition`, `Header`, `Generation`.
  - The `State` and `EventKind` constants.
  - Sentinels `ErrTopicAuthorization`, `ErrGroupAuthorization`,
    `ErrInvalidGroupID`, `ErrUnsupportedVersion`, `ErrCorruptMessage`, and new
    in iteration 2 `ErrSASLAuthentication`, `ErrSASLMechanism` and
    `ErrUnsupportedCodec`.
  - `HandlerError` (wraps a handler failure with partition and offset) and
    `DecodeError` (wraps a `Decoder` failure).
  - `Codec`, `RegisterCodec(id int8, c Codec)` and the codec IDs `CodecGzip`,
    `CodecSnappy`, `CodecLZ4`, `CodecZstd`: the public side of the doc's
    "a Codec registry can replace any of them".
- **Why:** each is needed to use the listed API (types it references, errors
  it returns, `errors.Is` targets for the fatal SASL codes) or to deliver a doc
  promise (replaceable codecs).

## 10. (removed: resolved by rev 81, see above)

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
- **Code does:** emits `HandlerTimeout`, saves commit points (only completed
  records), sends `LeaveGroup` and then waits for the stuck call to return,
  because a goroutine can't be killed. Only then does it rejoin with a fresh
  member ID. The same path runs when a revoke times out waiting for a handler.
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

## 14. Golden fixtures are hand-built, not captured

- **Section:** Testing, codec.
- **Doc says:** hex fixtures captured from real traffic.
- **Code does:** builds the expected bytes field by field from the protocol
  guide's layouts in an encoder-independent helper (`internal/wire/wire_test.go`).
- **Why:** no broker or Wireshark capture is available in this environment.
  Captured fixtures should be added when the real-broker tests run. The same
  applies to rev 81's "Golden Snappy (xerial), LZ4 and Zstd batches captured
  from a real broker" (see also entry 18).
- **Iteration 2:** the two SASL requests are covered the same way, and the
  SCRAM implementation is checked byte for byte against the RFC 5802
  (SHA-1) and RFC 7677 (SHA-256) example exchanges, client and server side.

## 15. The fuzz target checks for panics; the allocation bound is a unit test

- **Section:** Testing, fuzzing ("never an allocation larger than the input").
- **Code does:** the fuzz targets assert no panic and sane results. The
  allocation bound is enforced structurally (every array length is checked
  against the remaining bytes before `make`) and proven by
  `TestArrayLenRejectsHugeCount` with `runtime.MemStats`.
- **Why:** measuring allocation per fuzz input stops the world and slows
  fuzzing by orders of magnitude. The new `FuzzFlexible` target follows the
  same rule and also asserts no decoded field is longer than its input.

## 16. Backoff jitter has a floor

- **Section:** Network layer ("full jitter from 100 ms up to 10 s").
- **Code does:** draws uniformly from [Min/2, cap] instead of [0, cap].
- **Why:** a zero delay turns a retry loop into a spin.

## 17. Real-broker tests were written but not run

- **Section:** Testing, real brokers.
- **Code does:** `integration/` (`//go:build integration`),
  `docker-compose.yml`, `docker-compose.3.yml`, `docker-compose.sasl.yml`
  (SASL_SSL listener, certificates from `integration/gen-certs.sh`) and
  `make integration` / `integration-3` / `integration-sasl` are all in place.
  The tests compile and the certificate script and compose files were checked
  here, but this environment has no Docker daemon, so they have never run
  against a broker.

## 18. Snappy, LZ4 and Zstd are not decoded yet (expected gap)

- **Section:** Summary goals; RecordBatch v2 decoding; Key trade-offs,
  Compression.
- **Doc says:** all four codecs are built in; Snappy (xerial framing) and LZ4
  via `klauspost/compress` and `pierrec/lz4`, Zstd via `klauspost/compress`.
- **Code does:** gzip is built in (`internal/wire/codec_gzip.go`). Snappy, LZ4
  and Zstd each have their own file (`codec_snappy.go`, `codec_lz4.go`,
  `codec_zstd.go`) registered as built-ins, whose `Decompress` returns
  `ErrUnsupportedCodec` naming the missing module. `Run` stops with an error
  that `errors.Is(err, kago.ErrUnsupportedCodec)`. `RegisterCodec` replaces any
  built-in (tested with a Snappy-ID batch and a test codec).
- **Why:** this environment has no network, so the two modules cannot be
  downloaded, and hand-writing the decompressors was ruled out. Adding the
  modules is confined to those three files plus `go.mod`.
- **Not a doc change:** the doc is right; this is the one known gap of the
  build.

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


## 26. SASL mechanisms live in their own package

- **Section:** Architecture overview, package table.
- **Doc says:** `internal/conn` covers "Framing, pipelining, timeouts, TLS,
  SASL".
- **Code does:** `internal/conn` runs the TLS and SASL handshakes and
  re-authentication; the mechanisms themselves (PLAIN, SCRAM client, and the
  SCRAM server the fake cluster uses) are in `internal/sasl`.
- **Why:** the fake cluster needs the SCRAM server side, which does not belong
  in the connection package. The doc's table could list `internal/sasl`.
