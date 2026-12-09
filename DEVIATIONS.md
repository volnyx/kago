# Deviations from the design doc (rev 45)

Each entry gives the doc section, what the doc says, what the code does, and why.
Entries marked **doc should change** need a doc update before the next iteration.

## 1. Partition assignment is not user-replaceable (doc should change)

- **Section:** Summary and scope.
- **Doc says:** users can replace "partition assignment" along with offset
  storage, decoding, codecs and connections.
- **Code does:** the `Assignor` interface exists internally
  (`internal/group/assign.go`), but the public API exposes no hook to supply
  one.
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
    `ErrInvalidGroupID`, `ErrUnsupportedVersion`, `ErrCorruptMessage`.
  - `HandlerError` (wraps a handler failure with partition and offset) and
    `DecodeError` (wraps a `Decoder` failure).
  - `Codec` and `RegisterCodec(id int8, c Codec)`, the public hook the doc's
    "pluggable Codec" needs.
- **Why:** each is needed to use the listed API (types it references, errors
  it returns) or to deliver a doc promise (pluggable codecs).

## 10. `Retry` semantics

- **Section:** Public API.
- **Doc says:** only the signature `Retry(attempts int, backoff time.Duration)`.
- **Code does:** `attempts` is the total number of tries. Waits double each
  time (backoff, 2×, 4×…), and retrying stops early once the handler's context
  is done.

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
  Captured fixtures should be added when the real-broker tests run.

## 15. The fuzz target checks for panics; the allocation bound is a unit test

- **Section:** Testing, fuzzing ("never an allocation larger than the input").
- **Code does:** the fuzz targets assert no panic and sane results. The
  allocation bound is enforced structurally (every array length is checked
  against the remaining bytes before `make`) and proven by
  `TestArrayLenRejectsHugeCount` with `runtime.MemStats`.
- **Why:** measuring allocation per fuzz input stops the world and slows
  fuzzing by orders of magnitude.

## 16. Backoff jitter has a floor

- **Section:** Network layer ("full jitter from 100 ms up to 10 s").
- **Code does:** draws uniformly from [Min/2, cap] instead of [0, cap].
- **Why:** a zero delay turns a retry loop into a spin.

## 17. Real-broker tests were written but not run

- **Section:** Testing, real brokers.
- **Code does:** `integration/` (`//go:build integration`),
  `docker-compose.yml`, `docker-compose.3.yml` and `make integration` /
  `make integration-3` are all in place. The tests compile, but this
  environment has no Docker daemon, so they have never run against a broker.
