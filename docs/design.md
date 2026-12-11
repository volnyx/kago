<!--
Snapshot of the kago design doc (rev 140, version 96) exported from claude.ai on 2026-12-11.
The live doc is the source of truth: https://claude.ai/artifact/UhVW59o5aeZ6TognYZ4QZ6
Two diagrams (architecture layers, group state machine) are placeholders here.
Do not edit this copy to change the design; see CLAUDE.md.
-->

# kago — Design Proposal: A Native Go Kafka Consumer

Dec 9, 2026 · @Nia · Status: Draft for review

## Summary and scope

kago is a topic-centric Kafka consumer-group client for Go: one consumer reads one topic. It speaks the wire protocol directly, joins a group, receives partitions, fetches records and commits offsets, with at-least-once delivery by default. It is a robust, runnable core with modular parts: it puts performance, reliability and operability ahead of feature breadth, and lets users replace the parts that Kafka's own client design treats as replaceable (offset storage, partition assignment, decoding, codecs, connections, metrics, logging).

**Name.** Keep `kago`: Kafka + Go, four letters, and *kago* (籠) is Japanese for basket, which is what a consumer is. It reads well at the call site: `kago.New(cfg)`, `kago.Record`. (`kgo` is taken by franz-go's package; `kc` is too terse to search for.)

**Goals**

- **Topic-centric:** `Config.Topic` names exactly one topic. Two topics means two consumers, each with its own handler, policies and resources; they may share a group ID.
- **Group membership built for Kubernetes:** classic group protocol with cooperative-sticky rebalancing by default (eager range still available), opt-in static membership, and room for KIP-848 later.
- **Compatible from Kafka 2.4 onward:** 13 hand-written protocol APIs at pinned versions that every broker from 2.4 to the latest 4.x supports.
- **One connection per broker, never per partition,** plus one for the group coordinator; pipelined, with deadlines and reconnect with backoff.
- **Secure by configuration:** TLS (including client certificates) and SASL with PLAIN and SCRAM built in, other mechanisms pluggable.
- **Every compression codec Kafka uses** (gzip, Snappy, LZ4, Zstd), built in and decompressed as a stream so an oversized batch is refetched, never an error. A consumer cannot know in advance which codec a producer will use, so none is optional.
- **A minimal, hard-to-misuse API:** a per-record `Handler`, generic decoding through one small `Decoder[T]`, and three required config fields.
- **Concurrency inside one consumer:** one worker per assigned partition, capped by `MaxWorkers`, with strict ordering per partition.
- **Bounded memory and fair prefetch:** a consumer-wide byte budget and a per-partition byte cap.
- **Explicit delivery and commit choices:** at-least-once (default) or soft at-most-once; periodic (default) or instant commits.
- **Handler failures** are logged and retried, then stop the consumer unless `OnHandlerError` decides otherwise (drop, dead-letter).
- **Self-recovery made visible:** broker crashes, coordinator failover, lost sessions and full-cluster restarts need no application restart, and show up in `Health()`, `Events()`, logs and metrics.
- **Injectable observability:** a metrics interface any client plugs into (no-op when unset), and `log/slog` logging, `slog.Default()` unless configured.
- **Pluggable offset storage:** the broker by default, any store through an `OffsetStore` interface.
- **Standard library only,** except two widely used compression libraries; tested against an in-process fake cluster with chaos testing, and against real brokers.
- **The oldest Go release Go still supports** (now 1.26), raised when Go drops one, each February and August. Builds and benchmarks use the newest release.

**Non-goals** (each is a deliberate cut, listed so the extension path is explicit)

- **Several topics in one consumer, and regex subscriptions.** They make resources, policies and failures shared across topics. Run one consumer per topic instead.
- **A producer, for now.** It is planned as `kago.NewProducer`, independent of the consumer: the two never call each other and share only value types (`Record`, `Header`, `TopicPartition`, errors) and the internal transport. Tests and demos produce data with Kafka's own CLI.
- **Transactions, `read_committed` isolation, exactly-once.**
- **A batch handler.** Records are fetched in batches internally, because that is how the protocol works, but handlers receive one record at a time. A batch handler, when added, follows the same per-partition model.
- **Parallelism within a partition** (several workers on one partition). It changes commit semantics and the redelivery window; the internal commit-point interface leaves room for it.
- **Share groups** (KIP-932, queue-style consumption).
- **Follower fetching** (KIP-392). It is the planned first extension: routing is keyed by "read broker", not "leader", so it slots in without a redesign.
- **SASL mechanisms beyond PLAIN and SCRAM** (OAUTHBEARER, GSSAPI, cloud IAM variants). They plug in through the `SASL` interface.
- **The KIP-848 consumer protocol, for now.** The `membership` interface and the flexible-encoding primitives keep it an addition, not a redesign.
- **Fetch sessions** (KIP-227), truncation detection after an unclean leader election (`OffsetsForLeaderEpoch`), admin APIs. Fetch sessions are the next scalability item (see open questions).

## Architecture overview

kago is one public type over five internal packages. Each layer calls only the layers below it, and every piece of mutable state has exactly one owning goroutine.

&#91;embedded content: kago layers · public API on top, wire codec at the bottom\]

Records travel up the right side: fetchers fill per-partition queues, and workers run the application's `Handler` on them. Control travels down the left: offset saves, assign and revoke. A consumer holds at most one connection per broker plus one to the coordinator. On a 3-broker cluster its fixed cost is 14 goroutines whatever the partition count (manager, heartbeat, refresher, 3 fetchers, a reader/writer pair on each of 4 connections), plus min(`MaxWorkers`, assigned partitions) workers, and short-lived decode goroutines while a response is decoded.

| Package | Responsibility | Goroutines |
| --- | --- | --- |
| `kago` | `Config`, `Consumer`, `Handler`, `Decoder[T]`, `Typed`, `JSON`, `Health`, `Events`, errors | None of its own |
| `internal/work` | Per-partition workers, fair scheduler, commit points, panic recovery | min(`MaxWorkers`, assigned partitions) |
| `internal/group` | Coordinator discovery, join/sync, heartbeat, routing, `OffsetStore` calls (broker store is the default) | 2: manager, heartbeat |
| `internal/fetch` | Fetch loop per read broker, per-partition queues, byte budget | 1 per read broker |
| `internal/cluster` | Metadata snapshot, broker pool | 1: refresher |
| `internal/conn` | Framing, pipelining, timeouts, TLS, SASL | 2 per connection |
| `internal/wire` | Codec, API structs, RecordBatch, compression codecs and their registry | None |
| `cmd/kago-meta`, `cmd/kago-tail` | Demo CLIs | Their own main |

## Protocol layer (`internal/wire`)

Every exchange is a size-prefixed frame of big-endian primitives. kago pins one non-flexible version per API and checks the pins against the broker's `ApiVersions` response when each connection opens.

**Framing**

- Request: `int32 size` · header v1 (`int16 api_key`, `int16 api_version`, `int32 correlation_id`, nullable `client_id`) · body.
- Response: `int32 size` · header v0 (`int32 correlation_id`) · body.

**Pinned API versions**

| API | Key | Version | Why this version |
| --- | --- | --- | --- |
| ApiVersions | 18 | v2 | First request on every connection; validates the pins below |
| SaslHandshake | 17 | v1 | Picks the SASL mechanism, when SASL is configured |
| SaslAuthenticate | 36 | v1 | Carries SASL tokens in Kafka frames; returns the session lifetime (KIP-368) |
| Metadata | 3 | v7 | Returns a leader epoch per partition (KIP-320 fencing) |
| FindCoordinator | 10 | v2 | Locates the group coordinator |
| JoinGroup | 11 | v5 | `MEMBER_ID_REQUIRED` handshake (KIP-394), `group_instance_id` field |
| SyncGroup | 14 | v3 | Matches JoinGroup v5 |
| Heartbeat | 12 | v3 | Matches JoinGroup v5 |
| LeaveGroup | 13 | v3 | Member list form, used on shutdown |
| OffsetFetch | 9 | v5 | Returns committed leader epoch |
| OffsetCommit | 8 | v7 | Fenced by generation and member ID |
| ListOffsets | 2 | v4 | Earliest/latest reset with leader epoch |
| Fetch | 1 | v11 | Leader-epoch fencing, isolation level, `rack_id` for later follower fetching; session fields sent as "no session" |

**Why these versions, and which brokers.** The pins set kago's floor at **Kafka 2.4**: Fetch v11 arrived with follower fetching (KIP-392) in 2.4, and JoinGroup v5 with static membership in 2.3. Every pin is also at or past the Kafka 2.1 baseline that Kafka 4.0 kept when it dropped older versions ([KIP-896](https://cwiki.apache.org/confluence/display/KAFKA/KIP-896:+Remove+old+client+protocol+API+versions+in+Kafka+4.0)), and each is the last version before "flexible" encoding, so the codec needs one string format. The `ApiVersions` check turns a mismatch into a clear `ErrUnsupportedVersion` at connect time.

| Support level | Broker versions |
| --- | --- |
| Supported and tested in CI | 2.4 (the floor), 3.9 (last 3.x), 4.0, the latest 4.x |
| Works, not tested | 2.5 to 3.8, other 4.x releases |
| Not supported | Older than 2.4 |

**Forward compatibility.** Kafka's published plan keeps the classic group protocol on brokers through at least 6.0, even after the Java client switches to KIP-848 in 5.0 and drops classic in 6.0 ([rebalance protocol timeline](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/)). A future major release can raise the minimum API versions again, as 4.0 did; per-API version negotiation is the planned answer (see open questions).

**Codec design**

- `Encoder` appends to a `[]byte`; no `io.Writer`, no reflection. Length prefixes are written as placeholders and patched once the body is known.
- `Decoder` walks a `[]byte` with a sticky error: the first failure is recorded and every later read returns zero values. Decode functions read fields in a straight line and check `d.Err()` once at the end (the "errors are values" pattern).
- Array and byte lengths are bounds-checked against the remaining buffer before any `make`, so a corrupt count cannot allocate gigabytes.
- **Flexible-encoding primitives** (compact strings and arrays with unsigned-varint lengths, tagged fields) exist in `Encoder`/`Decoder` from day one, tested but unused by the pinned versions. KIP-848 and fetch sessions exist only in flexible versions, so this keeps them additions, not a codec rewrite.
- Each API is a pair of plain structs with `Encode(*Encoder)` / `Decode(*Decoder)`; a request implements `Key() int16` and `Version() int16`. Hand-written rather than generated from Kafka's JSON message specs: at 13 APIs, readable code beats a generator.

**RecordBatch v2 decoding**

A batch header is `baseOffset int64` · `batchLength int32` · `partitionLeaderEpoch int32` · `magic int8 (=2)` · `crc uint32` · `attributes int16` · `lastOffsetDelta int32` · timestamps · producer fields · `recordCount int32`. Each record inside uses zigzag varints for its length, deltas, key, value and headers; Go's `encoding/binary.Varint` already uses zigzag, so no custom varint code is needed. The cases a naive decoder gets wrong:

1. The record set can end in a **partial batch**, cut off at the fetch byte limit. Stop quietly; it is not an error, and the batch is fetched whole next time.
2. A batch can **start before** the requested offset. Skip records below the fetch position.
3. Verify **CRC-32C** (Castagnoli, `hash/crc32`) over attributes through the end of the batch.
4. **Control batches** (attribute bit 5) carry transaction markers. Skip their records but still advance the position.
5. After compaction a batch can hold fewer records than its offset span. The next position is `baseOffset + lastOffsetDelta + 1`, never `lastRecord.Offset + 1`.
6. **Compression** is attribute bits 0–2. All four codecs Kafka uses are built in, with nothing to import or configure: gzip, Snappy (the Java producer's xerial framing, or the single raw block librdkafka writes) and Zstd through `klauspost/compress`, and LZ4 frames through `pierrec/lz4`. These two modules are the core's only dependencies. They are there because a consumer cannot know which codec the next batch uses: producers and topic settings can change it at any time, so every codec must always be available. klauspost's gzip also inflates about 1.6 times as fast as the standard library's. A `Codec` registry can replace any codec. A codec's `NewReader` is called from several goroutines at once and must be safe for that. kago calls `Close` on the returned reader when it implements `io.Closer`, including when it stops mid-stream at `MaxBatchBytes`, so a codec can reuse its decoders. The built-in Zstd decoders are pooled that way and cap the decode window at 32 MiB: a frame asking for more is a corrupt batch. Snappy cannot be streamed within a block, so each block is decoded whole into a reused buffer and then streamed; a block that declares more output than Snappy can encode from its size is a corrupt batch. Only a codec ID Kafka does not define fails, with `ErrUnsupportedCodec`.
7. **Decompression is streamed, record by record,** never inflated whole. Decoding stops at a record boundary once `MaxBatchBytes` (default 32 MiB) of records is held; those records are delivered, and the next Fetch starts at the following offset. Kafka returns the same batch (a fetch offset inside a batch is allowed), kago skips what it already delivered without keeping it, and continues. An oversized batch therefore costs repeated decompression, never an error. The only fatal case is a single record larger than `MaxBufferedBytes`, which cannot be delivered within the configured memory ceiling.
8. **Timestamps:** a record carries `Timestamp` and `TimestampType` (`CreateTime` or `LogAppendTime`). Kafka's "no timestamp" sentinel `-1` decodes to the zero `time.Time`.
9. Magic v0/v1 message sets are rejected; Kafka 4.0 removed those formats too (KIP-724).

## Network layer (`internal/conn`)

Each broker connection is a pipelined, full-duplex stream. One writer goroutine and one reader goroutine share a FIFO of in-flight calls, matched by correlation ID.

**Structure**

```go
type call struct {
	corrID   int32
	req      wire.Request
	deadline time.Time
	done     chan result // buffered(1): the reader never blocks on a caller that left
}

type Conn struct {
	nc       net.Conn
	send     chan *call    // writer loop input
	inflight chan *call    // FIFO, cap = MaxInFlight (5): also the backpressure semaphore
	nextID   atomic.Int32
	closeErr error
	once     sync.Once
}

func (c *Conn) Do(ctx context.Context, req wire.Request, resp wire.Response) error
```

- **Writer loop:** encode into a pooled buffer (`sync.Pool`), patch the size prefix, write with a write deadline, then push the call onto `inflight`. It flushes a `bufio.Writer` only when `send` is empty, so bursts of requests share one syscall.
- **Reader loop:** `io.ReadFull` 4 bytes, check the size against `MaxResponseSize` (128 MiB), read the body, pop the head of `inflight`, and compare correlation IDs. A mismatch means the stream is out of sync, so the connection is closed and every pending call fails.
- **Why a FIFO and not a map:** Kafka answers requests on one connection in the order they were sent. A queue states that invariant in code and turns a violation into an immediate, loud failure; a map would hide it.
- **Why the size check matters:** dial the wrong port and the first 4 bytes of an HTTP reply, `"HTTP"`, decode as a 1.13 GiB frame. Without the check the client would try to allocate it.

**Timeouts and cancellation**

- Cancelling `ctx` releases the caller at once, but the request stays in flight. Its response is still read and then dropped, because a pipelined stream cannot skip a frame.
- A request whose deadline passes (request timeout plus `FetchMaxWait` for fetches) closes the whole connection. Every pending call fails with a retriable `ErrConnClosed`, and the next `Do` re-dials. This is the same policy as the Java client's `request.timeout.ms`.
- Close is idempotent (`sync.Once`); the first error wins and is returned to every waiter.

**Connection policy**

kago opens connections per broker, never per partition. Per-partition connections multiply sockets and file descriptors, and each one holds its own long-poll Fetch on the broker.

| Connection | How many | Carries |
| --- | --- | --- |
| Fetch | 1 per broker that is the read broker (today: the leader) for at least one owned partition | One Fetch covering all of that broker's partitions |
| Coordinator | 1 | JoinGroup, SyncGroup, Heartbeat, offset commits, later Metadata refreshes |
| Bootstrap | 1, briefly | The first Metadata request; closed once broker IDs are known |

The total is at most brokers + 1 per consumer, whatever the partition count: 3 brokers and 1,000 partitions is 4 connections and 3 Fetch requests per round. Across a group the brokers see members × (brokers + 1), the same as the Java client.

- **Why the coordinator has its own connection.** A Fetch is a long poll: the broker holds it up to `max_wait_ms` (500 ms). Since responses are ordered, anything queued behind it on the same connection waits too, and late heartbeats cost a rebalance. Metadata refreshes ride this connection as well, because it never holds a long poll.
- **Handshake, in order, on every connection** (coordinator included):
  1. TLS, when `Config.TLS` is set. The expected server name is set per broker host on each dial, because broker addresses come from metadata, not the seed list; without this, certificate checks fail on every broker but the seed.
  2. `ApiVersions`; a broker that lacks a pinned version is rejected here.
  3. SASL, when `Config.SASL` is set: `SaslHandshake` names the mechanism, then `SaslAuthenticate` rounds carry its tokens.
- **Re-authentication:** if `SaslAuthenticate` returns a session lifetime (KIP-368), the connection re-authenticates between requests before it expires. A failure closes the connection like any other I/O error; `SASL_AUTHENTICATION_FAILED` is fatal.
- **Re-dial** is lazy, with exponential backoff and full jitter from 100 ms up to 10 s, so a dead broker is not hammered. The backoff **resets to 100 ms after a successful connect**, so a recovered broker is not left on a 10 s retry.
- **Resolve the hostname on every dial.** Brokers on Kubernetes often come back with a new IP. `net.Dialer` resolves per dial, and the broker pool never caches IPs.
- `Config.Dial` stays as the low-level hook for tests (`net.Pipe`) and custom networking; TLS is applied on top of it.

**Memory**

Fetch response buffers are not pooled. Record keys and values are sub-slices of the response, so decoding allocates nothing per record. The cost is retention: keeping one small value alive keeps its whole response alive. A `CopyRecords` option is a one-line escape hatch if that ever matters.

## Cluster metadata and routing (`internal/cluster`)

Metadata is an immutable snapshot swapped through `atomic.Pointer`: readers never take a lock, and a single goroutine performs refreshes.

```go
type snapshot struct {
	brokers    map[int32]string               // node ID -> host:port
	leaders    map[TopicPartition]leader      // {node ID, leader epoch}
	partitions map[string]int32               // topic -> partition count
}

type Cluster struct {
	snap    atomic.Pointer[snapshot]
	brokers map[int32]*Broker  // lazily dialled; owns the broker's conns
	kick    chan struct{}      // buffered(1): coalesced refresh requests
}
```

- **Bootstrap:** shuffle the seed list and use the first broker that answers `ApiVersions` and `Metadata`; that connection then closes. Seeds are only a fallback when every known broker is unreachable, so they should point at a stable DNS name or load balancer, not at individual broker IPs.
- **Refresh triggers:** a timer (`MetadataMaxAge`, 5 min) and errors that mean the routing is stale: `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`, `UNKNOWN_TOPIC_OR_PARTITION`, `FENCED_LEADER_EPOCH`, `UNKNOWN_LEADER_EPOCH`, or a lost connection to a read broker.
- **Coalescing:** callers call `Invalidate()`, which does a non-blocking send on `kick`. One refresh runs at a time, at most every 100 ms. When a broker dies and hundreds of partitions fail at once, that is one Metadata request, not hundreds.
- **Never gives up:** a failed refresh retries with the shared backoff (capped at 10 s) until shutdown, trying known brokers first and then the seeds.
- **Every new snapshot is routed:** the manager runs `route()` on each snapshot, whatever triggered it. If a leader has already moved, the stuck fetcher is stopped early instead of waiting for its request timeout.
- **Leader epochs:** each Fetch sends the partition's `current_leader_epoch`. A broker with an older or newer view replies with a fencing error instead of serving stale data (KIP-320).
- **Broker lifecycle:** brokers missing from a new snapshot are closed; new ones are dialled on first use.
- **Topic changes:** if the topic's partition count changes, the cluster signals the group manager to rejoin so the assignment covers the new partitions.
- **Missing topic:** a topic that does not exist yet, or was deleted, is not an outage. `Health()` lists it under `Missing`, the state is Degraded (never Unavailable), a `TopicMissing` event fires, and kago re-checks until it exists; a deleted topic's partitions are dropped through a rejoin.
- **Unreachable advertised address:** when bootstrap worked but a broker's advertised `host:port` fails with a DNS error, refusal or no route, kago logs once at error level and emits `AdvertisedUnreachable`, naming the address and pointing at the broker's `advertised.listeners`, the most common Kafka setup mistake.

## Consumer group protocol (`internal/group`)

kago uses the classic group protocol with eager rebalancing only as a fallback (with the range assignor); the default is cooperative-sticky rebalancing (KIP-429). Eager rebalancing makes every member give up all its partitions on each rebalance, so the whole group pauses even for partitions that keep their owner. Cooperative rebalancing revokes only the partitions that actually move, over two short rounds, and works on every broker kago supports because it is entirely client-side. With opt-in static membership on top, a Kubernetes rolling deploy costs little or no processing time. KIP-848 (server-side, incremental, GA in Kafka 4.0) is the later extension.

**Lifecycle**

1. **Find the coordinator.** `FindCoordinator(key = group ID)` names the broker that owns the group; kago opens a dedicated connection to it.
2. **Join.** `JoinGroup` with an empty member ID returns `MEMBER_ID_REQUIRED` plus an assigned ID; the client joins again with that ID (KIP-394). It sends protocol type `consumer`, the subscription (version 1, with the partitions it currently owns, which cooperative rebalancing needs), a 45 s session timeout, a 5 min rebalance timeout, and `group_instance_id` when static membership is on. The response carries the generation ID, the leader's member ID and, for the leader only, every member's subscription.
3. **Sync.** The leader runs the assignor over **every member's topic**, not just its own (see shared group IDs below), and sends the plan in `SyncGroup`; followers send an empty list. Everyone receives their own partitions.
4. **Stable.** Heartbeat every 3 s. Load start offsets with `OffsetStore.Load` (`OffsetFetch` in the default broker store) for newly assigned partitions, route them to fetchers, start workers.
5. **Rebalance.** A heartbeat returning `REBALANCE_IN_PROGRESS` starts a new round. With cooperative rebalancing, the member keeps processing everything it owns while it rejoins; only partitions the new plan moves away are revoked, followed by a second short round that hands them to their new owner. Revoking a partition means: bump its generation, stop fetching it, cancel its handler context and **wait for its in-flight `Handle` call to return**, save its offset (unless `SkipRevokeCommit` is set), then call `OnRevoked`. With the eager fallback, every partition is revoked this way before rejoining.
6. **Leave.** On shutdown: drain in-flight handlers within `ShutdownTimeout`, save offsets, then `LeaveGroup` so the others rebalance at once. A static member skips `LeaveGroup`, so a restart within the session timeout keeps its partitions and nobody rebalances.

&#91;embedded content: group state machine · 5 states, 2 error paths\]

Only Stable delivers records. Every membership error passes through Revoke before rejoining, so offsets are committed and fetchers stopped first.

**Assignors**

- **Cooperative-sticky (default).** Keeps every partition with its current owner where possible, moves only what balance requires, and assigns across members whose subscriptions differ. It must handle members subscribed to different topics, the case older assignors got wrong.
- **Range (eager fallback).** Per topic: sort partitions and the members subscribed to it; each member gets *P / M* contiguous partitions and the first *P mod M* get one more. Deterministic and simple, for groups that cannot use cooperative rebalancing (for example during a migration from eager Java consumers).
- **Custom (`Config.Assignor`).** A public `Assignor` interface. The leader validates every plan (each partition exists, its member subscribes to the topic, no partition twice) and falls back to the default for that generation if a plan is invalid. Custom assignors should not add their own subscription metadata: Kafka can move a classic group to KIP-848 online only when the assignor embeds none.

All members of a group must offer the same assignor; a mismatch is fatal (`INCONSISTENT_GROUP_PROTOCOL`) with a message naming `Config.Assignor`. Moving a running group from eager to cooperative takes two rolling restarts, as with the Java client.

**Shared group IDs**

Kafka allows several consumers of different topics to share one group ID, and users do it. A group has one leader, picked by the coordinator from all its members, and that leader assigns partitions for every member's topic; consumers never talk to each other, only to the coordinator. So when a kago member leads a shared group, it fetches metadata for every member's topic and assigns them all, as the Java client does; otherwise the other deployment's topic would get no partitions. The cost of sharing is coupling, and the doc for users says so:

- every restart or scale-up in one deployment starts a rebalance for all of them (mild with cooperative rebalancing: members keep their partitions);
- each deployment waits on the leader, whichever deployment it belongs to, to receive its assignment;
- Kafka's offset-reset tool needs the whole group stopped, so resetting one topic means stopping every deployment that shares the ID.

The recommendation is one group ID per topic unless that coupling is wanted. Sharing is legitimate, so kago logs nothing about it.

**One owner for group state**

The whole state machine runs in one manager goroutine, so group state has exactly one writer and needs no locks. The heartbeat runs in its own goroutine and reports errors to the manager over a channel.

**Room for other rebalance protocols**

The manager talks to two internal interfaces, so a different protocol or assignor is a new implementation, not a redesign:

```go
// membership is how this member joins, stays in, and leaves the group.
type membership interface {
	Join(ctx context.Context) (Assignment, error)  // classic: JoinGroup + SyncGroup
	Heartbeat(ctx context.Context) error           // REBALANCE_IN_PROGRESS -> rejoin
	Leave(ctx context.Context) error
}
```

Today there is one membership, the classic protocol, which runs eager or cooperative depending on the assignor. KIP-848 would be a second membership built on the flexible-encoding primitives, with the broker computing assignments.

**Liveness versus progress**

The session timeout proves the process is alive, because heartbeats come from a background goroutine. It does not prove the application is making progress: a stuck handler would hold its partition forever. So each worker also measures **the time a single `Handle` call has been running**. Time spent waiting for data never counts, so a broker outage with nothing to deliver cannot look like a stuck application. If one call exceeds `RebalanceTimeout`, kago cancels that call's context and reports `HandlerTimeout` through `Events()`. The call then fails like any other (see Handler errors): `RetryAttempts` and `OnHandlerError` decide, and the member stays in the group. Only a call that ignores its context and is still running `SessionTimeout` later makes the member leave the group on purpose, so its partitions move: the last resort that Java's `max.poll.interval.ms` applies at once. The check counts calls once a second instead of reading the clock per record, so it fires within about 2 s after the limit.

**Static membership (opt-in)**

Setting `Config.InstanceID` (for example the pod name of a StatefulSet) makes the member static (KIP-345). kago sends `group_instance_id` on every group request and does not send `LeaveGroup` on shutdown, so a pod that restarts within `SessionTimeout` gets its partitions back and nobody rebalances. The flip side: on a real scale-down, its partitions sit idle until the session expires, so static members want a longer `SessionTimeout` than the default. Two pods with the same instance ID fence each other; the loser fails with `ErrFencedInstanceID` and a hint.

**Self-fencing**

A member cut off from its coordinator keeps its partitions in its own view while the group has already given them to someone else. Fencing stops its commits, but not its side effects. So if no heartbeat has succeeded for `SessionTimeout`, kago assumes the membership is lost: it emits `MembershipLost`, revokes its partitions locally (handlers stop), skips the commit the broker would reject, and rejoins. A coordinator answering `COORDINATOR_LOAD_IN_PROGRESS` counts as alive.

**Identifiers and what each one fences**

| Identifier | Set by | Fences or tracks |
| --- | --- | --- |
| Correlation ID | Client, per request | Which reply belongs to which request on one connection |
| Member ID | Coordinator | Who this consumer is in the group |
| Generation ID | Coordinator, per rebalance | Offset commits and buffered batches from an older rebalance |
| Group instance ID | User (static membership) | Identity that survives restarts |
| Group session | Timeout set by the client | When the coordinator declares a member dead; when kago fences itself |
| Leader epoch | Kafka's controller | Reads from stale partition leaders (KIP-320); recorded with each commit |
| SASL session | Broker | When a connection must re-authenticate (KIP-368) |

## Fetch pipeline and concurrency (`internal/fetch`)

One fetch goroutine per read broker pulls for every owned partition that broker serves, and appends each partition's records to that partition's own queue; workers drain the queues. The queues exist only inside the consumer: there is still one Fetch request per broker carrying all its partitions. When a response holds records for more than one partition, the fetcher decodes those partitions in parallel, at most GOMAXPROCS at a time, then queues them in response order. Decompression and record parsing are most of a fetcher's CPU, so this keeps one busy broker from being limited to one core; each partition's records and offsets come out exactly as before.

**Fetcher loop**

1. **Wait for the broker and the budget.** If this broker's last response carried `throttle_time_ms > 0` (a broker quota), wait that long before sending again, as KIP-219 requires. Then reserve bytes from the consumer-wide budget for this request.
2. **Pick eligible partitions.** A partition whose queue already holds `MaxBufferedPerPartition` bytes is left out of this round, so the response space goes to the others.
3. **Build one `Fetch`** for the eligible partitions: `replica_id = -1`, `max_wait_ms = FetchMaxWait`, `min_bytes = FetchMinBytes`, `max_bytes = FetchMaxBytes`, `isolation_level = 0`, `session_id = 0` / `session_epoch = -1` (no fetch session). Per partition: `fetch_offset`, `current_leader_epoch`, `partition_max_bytes = PartitionMaxBytes`.
4. **Rotate the partition order** every round. When a response hits `max_bytes`, partitions at the end of the list get nothing, so a fixed order would starve them.
5. **Decode and enqueue.** Decode each partition, handle its error code (see the error table), advance its fetch position, append the records to its queue tagged with the assignment generation, and give back any reserved bytes the response did not use.

**Why per broker, not per partition:** one Fetch carries every partition a broker leads. 1,000 partitions on 3 brokers is 3 goroutines and 3 requests per round, not 1,000.

**Routing partitions to fetchers.** Two separate mappings decide where a partition is read. Group assignment (Join/Sync, range assignor) decides which partitions this consumer owns and knows nothing about brokers. Routing then groups the owned partitions by their read broker from the current metadata snapshot. Today the read broker is always the leader; the name leaves room for follower fetching.

```go
// route groups owned partitions by read broker; partitions with no leader are parked.
func route(owned []TopicPartition, snap *snapshot) (byBroker map[int32][]TopicPartition, parked []TopicPartition)
```

The manager runs `route()` whenever the assignment or the snapshot changes and diffs the result against the running fetchers: a new broker gets a fetcher, an emptied one is stopped, and the rest receive `assign` or `revoke` commands on their control channel. A fetcher owns its partitions' fetch positions outright, and a partition always moves together with its position, so there is no shared position map and no lock.

Example: topic `orders` has 6 partitions over brokers B1 to B3, shared by consumers C1 and C2.

| Partition | Leader | Owner (range) | Fetched by |
| --- | --- | --- | --- |
| orders-0 | B1 | C1 | C1's B1 fetcher |
| orders-1 | B2 | C1 | C1's B2 fetcher |
| orders-2 | B1 | C1 | C1's B1 fetcher |
| orders-3 | B3 | C2 | C2's B3 fetcher |
| orders-4 | B2 | C2 | C2's B2 fetcher |
| orders-5 | B3 | C2 | C2's B3 fetcher |

C1 holds two fetch connections (B1 carrying {0, 2}, B2 carrying {1}) plus its coordinator connection, and never connects to B3. Kafka keeps leaders spread evenly across brokers, so fetchers end up evenly loaded too.

**Memory and fairness across partitions.** Imbalance can start at three stages, and each has its own control:

| Stage | Where imbalance comes from | Control |
| --- | --- | --- |
| Fetch request | One hot partition fills the response; partitions at the end of the list get nothing | `PartitionMaxBytes` caps each partition per response; order rotates every round; a partition with a full queue is skipped |
| Buffered memory | Large batches or one busy broker take all the memory | `MaxBufferedBytes` (default 64 MiB) is one budget per consumer, enforced by a FIFO byte-weighted semaphore: fetchers waiting for budget are served in arrival order, so no broker starves. Bytes return to the budget when their records are handed to a handler. |
| Processing | A slow or hot partition holds up the others | One worker per partition, a fair scheduler when workers are capped (see Processing model), commits tracked per partition |

Memory is therefore bounded by `MaxBufferedBytes`, whatever the batch sizes or partition count. When the application is slow, queues fill, fetchers stop asking for those partitions, and the data stays on the broker.

**Backpressure, end to end.** Kafka is pull-based, so backpressure means one thing: stop asking. Decoding a response never waits on handlers; what handlers control is whether the *next* request is sent:

1. **Connection:** at most 5 requests in flight (`MaxInFlight`); a sixth caller waits, cancellable by its `ctx`.
2. **Fetcher:** exactly one Fetch outstanding per broker; the next is sent only after the previous response has been decoded and queued.
3. **Eligibility:** a partition whose queue holds `MaxBufferedPerPartition` bytes is left out of the request. If none is eligible, the fetcher sleeps until a worker frees space (with a 100 ms re-check as a fallback).
4. **Budget:** the fetcher reserves bytes from `MaxBufferedBytes` before sending; if none are left it blocks, and the data stays on the broker. Records count at their decoded size, which compression can make many times the wire size. Before decoding each partition, the fetcher tops up its reservation from free budget without waiting, decodes no more than it holds, and leaves the rest on the broker to fetch again. When partitions decode in parallel, what it holds is split among them in proportion to their wire bytes, so together they still decode no more than it holds. Each batch is counted before it is queued, so a worker can never give back bytes that were not yet counted.
5. **Workers** take records off the queues only as fast as handlers finish, and give the bytes back as they do.

A slow handler therefore fills its own partition's queue, that partition drops out of requests, the shared budget eventually runs out, and the socket goes quiet. The overshoot is at most one response: Kafka always returns at least one whole batch.

**Byte limits, by layer.** Limits are in bytes, not message counts, because message sizes vary too much for a count to bound memory.

| Layer | Setting | Default | Bounds |
| --- | --- | --- | --- |
| Protocol, per request | `FetchMaxBytes` | 50 MiB | Compressed bytes the broker may return in one Fetch |
| Protocol, per request | `PartitionMaxBytes` | 1 MiB | The same, per partition |
| Decoding | `MaxBatchBytes` | 32 MiB | Records held from one batch at a time; beyond it, refetch from the next offset |
| Application | `MaxBufferedBytes` | 64 MiB | Memory held in queues across the whole consumer: the ceiling |
| Application | `MaxBufferedPerPartition` | 4 MiB | One partition's share, for fairness |

**Fetch tuning: latency versus throughput.** The same knobs as the Java client. `FetchMinBytes` and `FetchMaxWait` carry the trade-off:

| Goal | `FetchMinBytes` | `FetchMaxWait` | Effect |
| --- | --- | --- | --- |
| Lowest latency (default) | 1 | 500 ms | The broker answers as soon as any data exists |
| Balanced | 64 KiB | 100 ms | Fewer, fuller responses; at most 100 ms added latency |
| Highest throughput | 1 MiB | 500 ms | Fewest requests and least broker CPU; up to 500 ms added latency |

**Fencing stale batches:** revocation increments the generation before it stops the fetchers. Queues of revoked partitions are discarded, and any batch tagged with an older generation is dropped, so records already buffered for a lost partition never reach a handler.

**Two positions per partition**

| Position | Owned by | Advances when |
| --- | --- | --- |
| Fetch position | Fetcher | A batch is decoded |
| Consumed position | Worker | The record's `Handle` call returns nil |

Only the consumed position is ever committed. Committing the fetch position would skip records that were buffered but never processed.

## Processing model (`internal/work`)

One consumer processes its partitions in parallel, one worker per partition at a time, with strict ordering inside each partition. There is no need to run several consumer instances in one process to get concurrency.

- **Worker count:** min(`MaxWorkers`, assigned partitions). `MaxWorkers = 0` (default) means one worker per assigned partition. A higher `MaxWorkers` never starts more workers than partitions. The count is recalculated on every rebalance: workers start when the assignment grows and exit when it shrinks.
- **Why cap at all:** goroutines are cheap, so the cap exists to protect downstream systems, for example a database pool of 20 connections.
- **Fewer workers than partitions:** a worker takes the next partition that has records, runs up to a quantum (100 records or 10 ms, the time checked at least every 8 records), then puts the partition back at the end of the ready list. A partition belongs to at most one worker at a time, so ordering holds; a hot partition cannot keep a worker, and a cold one waits at most one round. With at least as many workers as partitions (the default), turns have no quantum: a partition keeps its worker until its queue is empty, because no other partition is waiting. Either way, a partition that gets new records wakes exactly one idle worker, never all of them.
- **Ordering limit:** a partition is Kafka's unit of ordering, so one partition never runs faster than one worker. Heavily skewed keys call for more partitions.
- **Handler context:** `Handle(ctx, r)` gets a context that kago cancels when the partition is revoked, when shutdown reaches its second phase, when the member fences itself after losing its session, and when one call runs past `RebalanceTimeout`. Cancelling `Run`'s context does not cancel handlers directly; it starts the graceful shutdown below. Handlers should pass `ctx` to downstream calls.
- **Two-phase shutdown, bounded by `ShutdownTimeout` (default 20 s).** Phase 1 stops fetching and lets in-flight handlers finish with live contexts while heartbeats continue. Phase 2, at the deadline minus a reserve of min(1/4, 5 s), cancels handler contexts. The reserve covers the final offset save and the leave. `Run` returns within `ShutdownTimeout`, inside Kubernetes' default 30 s grace period.
- **Commit point:** a record's offset becomes committable when its `Handle` returns nil (at-least-once) or when it is handed out (at-most-once), so the commit point per partition is simply the last such offset + 1. It sits behind a small internal interface, so a future per-key mode could swap in an out-of-order tracker without changing `Handler`.
- **Panics** inside `Handle` are recovered and treated as a failed try, with the stack in the error.
- **Handler errors:** a failed `Handle` is retried `RetryAttempts` times (default 1; zero or a negative value also means 1, so a wrong or forgotten setting never silently turns retries off; at-most-once mode does not retry). Before retry *n* the worker waits `Backoff(n)`, or retries immediately when `Backoff` is nil; the wait ends at once on revoke or shutdown. Every failed try is logged at warning level. When the retries run out, `OnHandlerError` decides: nil (default) stops `Run` with the error, and the record's offset is never saved, so nothing is lost. A hook that returns nil drops the record and moves on (`kago.Drop` logs and drops); a hook that sends the record elsewhere first is a dead-letter queue. A call cancelled for running past RebalanceTimeout is a failed try like any other; its error wraps context.DeadlineExceeded, so a hook can tell it apart. The liveness clock measures each `Handle` call, not the waits between them.
- **Why one worker per partition only:** several workers inside one partition would raise throughput for slow handlers on few partitions, but it breaks ordering, lets one slow record hold back every later commit, widens the redelivery window after a crash and slows revocation. That complexity is not worth it in the core.

## Offsets and delivery semantics

Two settings decide when an offset may be saved: `Delivery` (at-least-once by default, or a soft at-most-once) and `CommitMode` (`Periodic` by default, or `Instant`). Offsets go to a store the application can choose; the broker is the default.

|  | `CommitMode: Periodic` (default, every `CommitInterval` = 5 s) | `CommitMode: Instant` |
| --- | --- | --- |
| **At-least-once** (default) | An offset becomes saveable when its handler returns nil; saved every interval. A crash redelivers up to one interval of records. | Saved after each batch's handlers finish, before the partition takes its next batch. A crash redelivers at most one batch. |
| **At-most-once** (soft) | An offset becomes saveable when its record is handed out; saved every interval, and on revoke and clean shutdown. No redelivery across rebalances or restarts; a crash may redeliver up to one interval. No retries. | Each batch's end offset is saved before its records are handed out. A crash loses at most that batch and never redelivers. |

The 5 s default matches the Java consumer's auto-commit interval. Shorter adds writes to Kafka's offsets topic for little gain (kago already skips saves when nothing moved); longer widens the redelivery window after a crash. `Instant` costs one commit round trip per batch per partition, and blocks only that partition's worker.

**Pluggable storage.** Every offset read and write goes through one interface, so the group manager never knows where offsets live.

```go
type OffsetStore interface {
	// Load returns start offsets; a partition missing from the map falls back to StartOffset.
	Load(ctx context.Context, tps []TopicPartition) (map[TopicPartition]int64, error)
	// Save persists consumed offsets. gen lets a store reject writes from a stale member.
	Save(ctx context.Context, gen Generation, offsets map[TopicPartition]int64) error
}

type Generation struct {
	ID       int32
	MemberID string
}
```

- **Commits never wait on fetching or other partitions.** Each partition's commit point is its own value, written by its worker; a periodic save reads them under a brief lock without waiting on any handler. A partition stuck in a slow handler simply does not advance while every other partition keeps committing. Commits use the coordinator connection, so fetch long-polls never delay them, and one commit request is in flight at a time, so a slow coordinator delays the next save, never processing.
- **Where waiting is deliberate:** revoke waits for that partition's in-flight handler (bounded by the rebalance timeout) so it never commits for a partition it no longer owns; shutdown follows the two-phase sequence bounded by `ShutdownTimeout`.
- **Default store: `brokerStore`.** `Load` is `OffsetFetch`; `Save` is `OffsetCommit` carrying the generation ID, member ID, `group_instance_id` when static, and the leader epoch of the last processed record's batch (for future truncation detection). If a rebalance already happened, the coordinator rejects the commit with `ILLEGAL_GENERATION`, and the new owner reprocesses from the last good commit.
- **Custom stores keep the fencing.** `Save` receives the generation so a database store can make the same check, for example a conditional write that fails when the stored generation is newer.
- **Offsets in the application's own transaction.** An app that writes results and offsets in one database transaction implements `Load` against its own table and a `Save` that does nothing. That covers what a `Seek` API would, so kago has none.
- **What gets saved:** the *next* offset to read, i.e. last processed + 1. Saving the last processed offset itself is the classic off-by-one that redelivers one record per partition on every restart.
- **Start position:** `Load` at assignment. A partition with no saved offset is resolved with `ListOffsets` at timestamp `-2` (earliest) or `-1` (latest), per `StartOffset`. `OFFSET_OUT_OF_RANGE` during a fetch (retention deleted the data) uses the same rule, logs a warning and emits an event, because data was skipped.
- **On revoke and shutdown:** unless `SkipRevokeCommit` is set, kago saves after in-flight handlers return and before rejoining, so the next owner starts where this member stopped. Set it when the application saves in `OnRevoked` itself or keeps offsets in its own transactions.
- **Exactly-once** is out of scope. It needs a transactional producer that commits consumer offsets inside the same transaction.

## Public API

The public API is one `Handler` plus three calls. Only three config fields are required; every other field has a safe zero-value default and is validated in `New`. Everything else lives under `internal/`, so it can change without breaking users.

```go
package kago

// Handler processes one record. Returning nil marks it done, so its offset can be saved.
type Handler interface {
	Handle(ctx context.Context, r Record) error
}

type HandlerFunc func(ctx context.Context, r Record) error

type Middleware func(Handler) Handler // logging, metrics, tracing

type Record struct {
	Topic         string
	Partition     int32
	Offset        int64
	Key           []byte // aliases the fetch buffer
	Value         []byte
	Headers       []Header
	Timestamp     time.Time // zero when the producer set none
	TimestampType TimestampType // CreateTime | LogAppendTime
}

// Typed decoding: one interface, one adapter, one built-in.
type Decoder[T any] interface {
	Decode([]byte) (T, error)
}

type DecodeFunc[T any] func([]byte) (T, error) // a plain func is a Decoder

type Message[T any] struct {
	Topic         string
	Partition     int32
	Offset        int64
	Key           []byte
	Value         T
	Headers       []Header
	Timestamp     time.Time
	TimestampType TimestampType
}

func Typed[T any](d Decoder[T], handle func(context.Context, Message[T]) error) Handler
func JSON[T any]() Decoder[T] // stdlib encoding/json

// Drop logs a record whose handler kept failing and skips it. Use as Config.OnHandlerError.
func Drop(ctx context.Context, r Record, err error) error

// Codec decompresses one batch's records section as a stream. NewReader is called
// from several goroutines at once; kago calls Close on the reader when it is an io.Closer.
type Codec interface {
	NewReader(src []byte) (io.Reader, error)
}

// RegisterCodec replaces the codec for a Kafka codec ID (CodecGzip, CodecSnappy,
// CodecLZ4, CodecZstd); call it at startup. All four are built in; this replaces one.
func RegisterCodec(id int8, c Codec)

// Assignor plans which member gets which partitions (run by the group leader).
type Assignor interface {
	Name() string // protocol name, the same on every member
	Assign(members []GroupMember, partitions map[string]int32) map[string][]TopicPartition
}

type GroupMember struct {
	ID         string
	InstanceID string
	Topics     []string
	Owned      []TopicPartition // for sticky and cooperative assignors
}

// SASL authenticates each connection. PLAIN and SCRAM are built in.
type SASL interface {
	Mechanism() string
	Begin(ctx context.Context) (SASLSession, error) // one per connection
}

type SASLSession interface {
	Step(challenge []byte) (token []byte, done bool, err error)
}

func Plain(user, pass string) SASL
func ScramSHA256(user, pass string) SASL
func ScramSHA512(user, pass string) SASL

func New(cfg Config, h Handler, mw ...Middleware) (*Consumer, error)
func (c *Consumer) Run(ctx context.Context) error // blocks; nil after ctx cancel and a clean leave
func (c *Consumer) Health() Health                // snapshot for readiness probes
func (c *Consumer) Events() <-chan Event          // buffered and lossy; never blocks the consumer
```

**Config**

```go
type Config struct {
	// Required.
	Brokers []string // bootstrap "host:port"; prefer a stable DNS name
	GroupID string
	Topic   string   // exactly one topic

	// Optional: zero values mean the defaults shown.
	ClientID         string        // "kago"
	TLS              *tls.Config   // nil = plaintext
	SASL             SASL          // nil = no authentication
	InstanceID       string        // "" = dynamic member; set for static membership
	Assignor         Assignor      // nil = cooperative-sticky; kago.Range() for eager
	MaxWorkers       int           // 0 = one per assigned partition
	StartOffset      StartOffset   // Earliest (default) | Latest

	Delivery         Delivery      // AtLeastOnce (default) | AtMostOnce (soft)
	CommitMode       CommitMode    // Periodic (default) | Instant
	CommitInterval   time.Duration // 5s, for Periodic
	SkipRevokeCommit bool          // false = save offsets on revoke and shutdown
	Offsets          OffsetStore   // nil = broker store

	RetryAttempts  int                                                // retries after a failed Handle; values below 1 mean 1
	Backoff        func(retry int) time.Duration                      // nil = retry immediately
	OnHandlerError func(ctx context.Context, r Record, err error) error // after the last retry; nil = stop Run

	SessionTimeout    time.Duration // 45s; longer for static members
	HeartbeatInterval time.Duration // 3s
	RebalanceTimeout  time.Duration // 5m; also how long one Handle call runs before its ctx is cancelled
	ShutdownTimeout   time.Duration // 20s; Run returns within it
	MaxUnavailable    time.Duration // 2m; then Run returns ErrUnavailable

	FetchMinBytes           int32         // 1
	FetchMaxWait            time.Duration // 500ms
	FetchMaxBytes           int32         // 50 MiB
	PartitionMaxBytes       int32         // 1 MiB
	MaxBatchBytes           int64         // 32 MiB of records from one batch at a time
	MaxBufferedBytes        int64         // 64 MiB for the whole consumer
	MaxBufferedPerPartition int64         // 4 MiB

	Metrics Metrics      // nil = no-op
	Logger  *slog.Logger // nil = slog.Default()
	Dial    func(ctx context.Context, network, addr string) (net.Conn, error) // tests, custom networking

	OnAssigned func(ctx context.Context, tps []TopicPartition)
	OnRevoked  func(ctx context.Context, tps []TopicPartition)
}
```

**Compression codecs.** All four are built in, so there is nothing to configure. `RegisterCodec` replaces one at startup, for example to wrap it with instrumentation.

`New` checks the whole config at once and reports every problem together: `host:port` brokers, a non-empty topic, `HeartbeatInterval` below `SessionTimeout`, `RebalanceTimeout` at least `SessionTimeout`, `MaxBatchBytes` and `MaxBufferedPerPartition` within `MaxBufferedBytes`, no negative durations or sizes. It warns about session timeouts outside the broker's usual bounds and about static membership with a short session. A second `Run` call returns an error.

Every boolean is phrased so that `false` is the safe choice, which is why the revoke option is `SkipRevokeCommit` rather than a `CommitOnRevoke` that would default to off.

**Health and events**

```go
// Health answers one question, for readiness probes: can this consumer do its work?
type Health struct {
	State       State // Healthy | Degraded | Unavailable
	Since       time.Time
	Coordinator bool             // reachable
	Brokers     map[int32]bool   // reachable, per read broker
	Parked      []TopicPartition // owned, but no leader yet
	Missing     bool             // the topic does not exist (yet)
}

type Event struct {
	Kind EventKind // BrokerDown, BrokerUp, CoordinatorLost, CoordinatorFound, PartitionsParked,
	               // Rebalanced, MembershipLost, TopicMissing, AdvertisedUnreachable,
	               // OffsetReset, HandlerTimeout, EventsDropped
	Time       time.Time
	Broker     int32
	Partitions []TopicPartition
	Err        error
}
```

Wire `Health()` to a **readiness** probe only. A liveness probe that restarts pods during a broker outage turns one outage into a rebalance storm. Lag and buffered bytes are metrics, not health (see Observability).

**Usage**

```go
c, err := kago.New(kago.Config{
	Brokers: []string{"kafka:9092"},
	GroupID: "billing",
	Topic:   "orders",
}, kago.Typed(kago.JSON[Order](), func(ctx context.Context, m kago.Message[Order]) error {
	return bill(ctx, m.Value)
}))
if err != nil {
	log.Fatal(err)
}

ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
if err := c.Run(ctx); err != nil {
	log.Fatal(err) // handler error, fatal Kafka error, or ErrUnavailable
}
```

Two topics means two consumers, each with its own `Run`; they can share a group ID, with the coupling described under shared group IDs.

**What `Run` returns.** nil after `ctx` is cancelled and the member has left cleanly. Otherwise one of three: a handler's error once its tries ran out and `OnHandlerError` did not drop it, a fatal Kafka error as `*kago.Error` (authentication or authorization, invalid group, unsupported version, corrupt batch), or `ErrUnavailable` once nothing could be fetched for `MaxUnavailable`. Transient errors never reach `Run`; they show in `Health()`, `Events()` and the log. A loop that treats every error as fatal therefore survives a 3-second blip but exits on a real outage, and the pod restart makes it visible.

**Decoding cost.** A `Typed` handler costs a few nanoseconds per record over a raw one (a call through Go's generic dictionary), and decoding runs in the workers, so it scales with `MaxWorkers`. `JSON` uses stdlib reflection with several allocations per record: a convenience. Hot paths should pass a faster `Decoder`.

**Producer (planned).** `kago.NewProducer` will live in the same package and stay independent of the consumer: neither calls the other. They share only value types (`Record`, `Header`, `TopicPartition`, `*kago.Error`) and the internal transport (`wire`, `conn`, `cluster`, with TLS and SASL), so the producer can be designed on its own terms later.

## Observability

Metrics and logs are injected, never hard-wired: kago ships a small metrics interface any client can plug into, and logs through `log/slog`. With nothing configured, metrics cost one interface call to a no-op and logs go to `slog.Default()`.

**Metrics interface**

```go
type Metrics interface {
	Counter(name, unit, desc string) Counter
	Gauge(name, unit, desc string) Gauge
	Histogram(name, unit, desc string) Histogram
}
type Counter interface{ Add(v int64, a Attrs) }
type Gauge interface{ Set(v float64, a Attrs) }
type Histogram interface{ Record(v float64, a Attrs) }

type Attrs []Attr // built once per partition or broker and reused: no allocation per call
type Attr struct{ Key, Value string }
```

- **No metrics library dependency, no adapters shipped.** Plugging in OpenTelemetry or Prometheus client\_golang is about 30 lines of user code; the README shows both.
- **Default `nil` means no metrics and no per-record cost:** the worker reads no clock and makes no metrics call per record. With an adapter set, the only per-record instrument is the handler time, messaging.process.duration, recorded exactly at one clock read per record: a record's end time is the next record's start, read again after a batch change or an offset save. Counts are added once per batch. How far behind a partition is comes from kago.consumer.lag and the broker, not from per-record timestamps. The adapter alone decides; there is no other switch.
- **Names** follow OpenTelemetry's messaging conventions where they exist, pinned to one version since those conventions are still in development: `messaging.client.consumed.messages`, `messaging.process.duration`, `messaging.client.operation.duration`, with `messaging.system=kafka`, `messaging.destination.name`, `messaging.consumer.group.name`. Client internals use a `kago.` prefix: `kago.consumer.lag`, `kago.buffer.bytes`, `kago.rebalances`, `kago.broker.connected`, `kago.commit.duration`.
- **Lag** is reported here, not in `Health()`: the latest high watermark minus the next offset to process, per partition. It is real-time but disappears with the pod; broker-side lag (committed offset versus log end, from tools such as Burrow or `kafka-consumer-groups.sh`) is the one to alert on when consumers may be down.
- **Cardinality:** the partition attribute is opt-in.

**Logs**

- `Config.Logger *slog.Logger`; nil means `slog.Default()`. zap, zerolog and logrus users bridge through their slog handlers; `log.Logger` users wrap it with `slog.NewTextHandler`.
- Every record carries `component=kago` plus structured keys (`broker`, `topic`, `partition`, `err`), so kago's lines can be filtered or routed apart from the application's own.
- State changes are logged once (broker down and back, coordinator lost and found, health state); per-retry detail goes to debug; a failing periodic save warns once per streak. A 3 s full-cluster outage produces about 8 warning-level lines, not dozens.
- Anything that needs action reaches the application through `Run`'s return value and `Events()`, not only through logs.

## Error handling

Every Kafka error code maps to one of six actions; only the last class ever reaches the application.

| Class | Error codes (number) | kago action |
| --- | --- | --- |
| Network | EOF, reset, timeout, `ErrConnClosed` | Close the connection, re-dial with backoff, retry. On the coordinator connection: find the coordinator again. On a fetcher: refresh metadata. |
| Routing | `NOT_LEADER_OR_FOLLOWER` (6), `LEADER_NOT_AVAILABLE` (5), `UNKNOWN_TOPIC_OR_PARTITION` (3), `FENCED_LEADER_EPOCH` (74), `UNKNOWN_LEADER_EPOCH` (75) | Return the partition to the manager, refresh metadata, re-route to the new leader's fetcher. |
| Offset | `OFFSET_OUT_OF_RANGE` (1) | Reset to earliest or latest per `StartOffset`; log a warning. |
| Coordinator | `COORDINATOR_NOT_AVAILABLE` (15), `NOT_COORDINATOR` (16) | Find the coordinator again. `COORDINATOR_LOAD_IN_PROGRESS` (14): back off and retry the same broker. |
| Membership | `REBALANCE_IN_PROGRESS` (27), `ILLEGAL_GENERATION` (22), `UNKNOWN_MEMBER_ID` (25), `MEMBER_ID_REQUIRED` (79) | Revoke and rejoin. `UNKNOWN_MEMBER_ID` also clears the member ID; `MEMBER_ID_REQUIRED` rejoins with the ID it returned. |
| Fatal | `TOPIC_AUTHORIZATION_FAILED` (29), `GROUP_AUTHORIZATION_FAILED` (30), `SASL_AUTHENTICATION_FAILED` (58), `UNSUPPORTED_SASL_MECHANISM` (33), `INVALID_GROUP_ID` (24), `INCONSISTENT_GROUP_PROTOCOL` (23, hint names `Config.Assignor`), `INVALID_SESSION_TIMEOUT` (26, hint names the broker's bounds), `FENCED_INSTANCE_ID` (82, `ErrFencedInstanceID`), `UNSUPPORTED_VERSION` (35), `CORRUPT_MESSAGE` (2), CRC mismatch | Stop; `Run` returns a `*kago.Error`. |

Retries use the same backoff helper everywhere (100 ms to 10 s, full jitter), and every retry loop also watches the consumer's close channel, so cancelling `Run`'s context is never stuck behind a retry.

## Failure scenarios and recovery

kago recovers from broker crashes, coordinator failover and full-cluster restarts without an application restart, and never hides them. During an outage `Run` keeps running, `Health()` reports the degraded state, and `Events()` emits what changed (`BrokerDown`, `CoordinatorLost`, `PartitionsParked`, then `BrokerUp`, `CoordinatorFound`). If nothing can be fetched for `MaxUnavailable` (2 min), `Run` returns `ErrUnavailable`, so a long outage restarts the pod and shows up in monitoring while short blips stay silent.

**A partition leader crashes (say B2)**

1. **Detection.** If the broker process dies, the operating system resets the connection and the B2 fetcher learns at once. If the host vanishes (power loss, network split), the request timeout on the waiting Fetch catches it (request timeout + `FetchMaxWait`), with Go's default TCP keepalive (15 s) as a backstop.
2. **Hand back.** The B2 connection closes; the fetcher returns all its partitions with their fetch positions to the manager. Fetchers on B1 and B3 carry on untouched.
3. **Wait for a leader.** The manager refreshes metadata. While the controller elects new leaders, those partitions show no leader, so `route()` parks them and the refresh retries with backoff. KRaft declares a crashed broker dead after `broker.session.timeout.ms` (9 s by default); a controlled shutdown moves leadership almost at once.
4. **Re-route.** Once new leaders exist, usually on B1 or B3, the parked partitions join those brokers' existing Fetch requests, usually with no new connection. Each resumes at the exact position it left: nothing skipped, nothing fetched twice.
5. **Early exit.** Any refresh that already shows the move, whatever triggered it, stops the stuck fetcher before its timeout.

**The group coordinator crashes**

1. Heartbeats or commits fail with `NOT_COORDINATOR` or a connection error; the manager runs `FindCoordinator` again and reaches the new leader of the group's `__consumer_offsets` partition.
2. Fetching does not stop: fetchers do not depend on the coordinator. Only offset saves wait, and are retried at the next interval.
3. Group membership is stored in `__consumer_offsets`. The new coordinator loads it (answering `COORDINATOR_LOAD_IN_PROGRESS` meanwhile; kago backs off) and keeps the same members and generation, so **no rebalance happens** if this finishes within the 45 s session timeout.
4. Otherwise the member has expired: the next heartbeat gets `UNKNOWN_MEMBER_ID`, and kago revokes and rejoins with a new member ID.

**A failed broker comes back**

No special code. By then its partitions are fetched elsewhere. The broker rejoins as a follower, catches up, and Kafka's preferred leader election (`auto.leader.rebalance.enable`, checked every 5 min by default) moves leadership back. The current fetcher gets `NOT_LEADER_OR_FOLLOWER`, metadata refreshes, `route()` maps the partitions back, and the broker pool opens a fresh connection: the ordinary leader-move path.

**The whole cluster restarts**

Every connection fails. Metadata refreshes retry forever, capped at 10 s, trying known brokers and then the seeds. When the cluster returns, the coordinator reloads the group; the next heartbeat is either accepted, or answered with `UNKNOWN_MEMBER_ID`, after which kago rejoins and resumes from saved offsets.

**A member is cut off from its coordinator**

If no heartbeat succeeds for `SessionTimeout`, the member fences itself: `MembershipLost`, partitions revoked locally (handlers stop), no commit, rejoin. Without this, a member on the wrong side of a network split would keep processing partitions the group has already given to someone else.

**The topic is missing or deleted**

Not an outage: the state is Degraded, `Health().Missing` is set, `TopicMissing` fires, and kago keeps checking until the topic exists. A deleted topic's partitions are dropped through a rejoin.

**Brokers advertise an unreachable address**

Bootstrap works but every broker connection fails: kago reports `AdvertisedUnreachable` once, naming the address and pointing at `advertised.listeners`, and keeps retrying in case it is transient.

**A batch decompresses to more than `MaxBatchBytes`**

Not an error: kago delivers the records it decoded up to the limit and fetches again from the next offset (see RecordBatch decoding).

**What does not recover on its own**

- **Fatal errors** such as revoked ACLs or a broker downgraded below the pinned versions. `Run` returns them.
- **Unclean leader election.** A replica that was not in sync becomes leader and the log is truncated below our position. Phase 1 hits `OFFSET_OUT_OF_RANGE` and falls back to the reset policy with a loud warning, so records may be skipped or repeated. Proper handling needs `OffsetsForLeaderEpoch`; this is a known gap.
- **Every broker at a new address and stale seeds.** kago cannot find the cluster. Seeds should point at a stable DNS name or load balancer.

The worst case for delivery across all of these is duplicates: a save lost during the outage plus a rebalance means some records are processed again, within at-least-once.

## Key trade-offs

Each decision favours a smaller, provably correct core over throughput or features, and each names what it costs.

| Decision | Chosen | Alternative | Why, and what it costs |
| --- | --- | --- | --- |
| Topics per consumer | Exactly one (`Config.Topic`) | A topic list or regex | Each topic gets its own handler, policies, budget and failure domain. Cost: one extra socket per broker plus a coordinator connection per extra topic. |
| Protocol versions | One pinned, non-flexible version per API; floor Kafka 2.4 | Negotiate a range; flexible versions | One code path per API and one string encoding. Cost: no KIP-848 and no newer Fetch versions until negotiation is added. |
| Codec | Hand-written structs | Generate from Kafka's JSON message specs | 13 APIs are small enough to maintain by hand under golden-byte tests. Past \~20 APIs, a generator wins. |
| In-flight matching | FIFO queue | `map[corrID]` | Kafka orders responses per connection; a queue enforces that and exposes desyncs. |
| Cancellation | Release the caller, drop the response later | Close the connection on cancel | Cancel is common (shutdown, short ctx) and must not thrash connections. Only a hard timeout closes. |
| Connections | One per read broker, plus one for the coordinator | One per partition; one per broker shared with group traffic | Connections scale with brokers, not partitions. The coordinator connection keeps heartbeats from queueing behind long-poll fetches. |
| Rebalancing | Cooperative-sticky by default; eager range available; static membership opt-in | Eager only; KIP-848 now | Only moved partitions pause, on every broker from 2.4. Cost: two rounds per rebalance and a more complex assignor; KIP-848 later. |
| Shared group IDs | Supported: the leader assigns every member's topic | Assign only the leader's topic | Matches Kafka and the Java client; otherwise another deployment's topic starves. Cost: users must be told about the coupling. |
| Processing | One worker per partition at a time, capped by `MaxWorkers` | Several workers per partition; several consumers per process | Strict order per partition and a trivial commit point. Cost: a hot partition is limited to one worker. |
| Prefetch | Byte budget for the consumer, byte cap per partition | One shared channel; message counts | Memory bounded in bytes whatever the message sizes, and no partition starves another. |
| Oversized batches | Streamed decompression; refetch from the next offset past `MaxBatchBytes` | Fail with an error; inflate whole batches | Valid data never stops a partition. Cost: a huge batch is decompressed more than once. |
| Delivery and commits | At-least-once and `Periodic` by default; soft at-most-once and `Instant` available | Synchronous commit per record | Fast by default, stronger guarantees on request. Cost: `Instant` adds a commit round trip per batch. |
| Offset storage | Pluggable `OffsetStore`, broker by default | Broker only | The application picks storage and semantics; passing the generation to `Save` keeps fencing for custom stores. |
| API shape | Per-record `Handler`; kago owns the loop | Pull iterator; channel; batch API | Saving after success, per-partition parallelism and safe revocation become automatic. Cost: less control over the loop. |
| Decoding | One generic `Decoder[T]`, satisfied implicitly | Deserializer registry; decoder picked by type | Any type or func with `Decode` plugs in with no registration. Cost: a few nanoseconds per record. |
| Handler errors | 1 retry by default, each failure logged, then stop; `OnHandlerError` can drop or dead-letter | Retry forever; skip silently | Transient failures pass and nothing is lost silently. Cost: a poison message stops the consumer unless `OnHandlerError` handles it. |
| Outage visibility | `Health()`, `Events()`, logs, metrics; `ErrUnavailable` after `MaxUnavailable` | Return every transient error | Blips stay silent and real outages are loud. |
| Observability | Metrics interface with no-op default; `slog`, `slog.Default()` unless set | Bundled Prometheus or OpenTelemetry adapters | No metrics library to depend on, and any backend fits. Cost: about 30 lines of user code per backend. |
| Liveness clock | Duration of one `Handle` call; self-fencing after `SessionTimeout` without heartbeats | Time since the last poll | Waiting for data must not look like a stuck handler, and a cut-off member must stop. |
| Stuck handler | Cancel the call at `RebalanceTimeout`; it fails through retries and `OnHandlerError`; leave the group only if it ignores its context for `SessionTimeout` more | Leave the group at once (Java) | One poison record should not move every partition of a healthy member, and leaving again on each new owner is a rebalance storm. Leaving stays for a goroutine that cannot be stopped. |
| Record memory | Alias the fetch buffer | Copy each key and value | Zero allocations per record. Cost: one retained value pins its whole response. |
| Compression | All four codecs built in (`klauspost/compress`, `pierrec/lz4`), replaceable through `Codec` | gzip in the core, the rest in a companion module (one import) | A consumer cannot know which codec the next batch uses, and producers or topic settings can change it at any time, so a consumer missing one would stop in production. Every topic decodes out of the box. Cost: two widely used, well-maintained dependencies in the core. |
| Exactly-once | Not supported | Transactions | Needs a transactional producer. |

## Testing strategy

Every behaviour in this design has a test, run under the race detector. Most run against an in-process fake cluster that speaks the real protocol; real-broker tests run separately with Docker.

- **Codec:** golden-byte tests for every request; round-trip tests for every response struct and the flexible-encoding primitives; an undefined codec ID fails with ErrUnsupportedCodec; golden gzip, Snappy (xerial and raw), LZ4 and Zstd batches from the Java and librdkafka producers, every reader closed (also mid-stream), and a Zstd frame over the 32 MiB window cap rejected as corrupt.
- **Fuzzing:** `go test -fuzz` on `Decoder`, the RecordBatch parser, flexible decoding and each codec's reader. Any input returns an error, never a panic, never an allocation larger than the input.
- **Streaming decompression:** a batch larger than `MaxBatchBytes` is delivered in pieces through refetches, with no record lost or repeated; a single record larger than `MaxBufferedBytes` fails with an error naming the setting; a decompression bomb stays within memory.
- **Connection:** a scripted fake broker on `net.Pipe` covers correlation-ID mismatches, oversized frames, missing responses, `ctx` cancellation, backoff reset, TLS server names and client certificates, SASL PLAIN and SCRAM with bad credentials and re-authentication.
- **Fake cluster (`internal/kfake`):** the wire protocol over localhost TCP for all 13 APIs, several brokers, a coordinator with static-membership and cooperative semantics, a test-only produce path, and fault injection (kill and restart brokers, move leaders and the coordinator, stall or drop connections, throttle, garbage frames, every codec).
- **Group:** cooperative-sticky keeps owners and moves only what balance needs; members with different topics in one shared group all get their partitions; eager range still works; static restart without rebalance; duplicate instance IDs fenced; self-fencing after a lost session; mismatched assignors fail with a clear error.
- **Processing:** strict order per partition; worker count follows `MaxWorkers` and rebalances; fairness with fewer workers than partitions; one wake-up per newly ready partition; revoke waits for in-flight handlers; two-phase shutdown within `ShutdownTimeout`; retries, `Backoff`, `OnHandlerError`, `kago.Drop`; panics recovered; a call past `RebalanceTimeout` cancelled and retried or handed to `OnHandlerError`, and a call that ignores its context makes the member leave.
- **Delivery and commits:** at-least-once and at-most-once under `Periodic` and `Instant`, including crash and rebalance cases; a stuck partition never delays other partitions' commits; `SkipRevokeCommit`; stale-generation saves rejected; committed leader epochs.
- **Prefetch:** buffered memory within `MaxBufferedBytes` plus one response, compressed data included at its decoded size; a batch a worker releases before the fetcher has counted it never leaks budget; partitions decoded in parallel keep their order and stay within the budget; a hot partition does not starve others; `throttle_time_ms` honoured.
- **Visibility:** `Health()`, `Events()`, logs and metrics during outages, missing topics and unreachable advertised addresses; `ErrUnavailable` after `MaxUnavailable`; a full `Events()` buffer never blocks; with no metrics set, the per-record path reads no clock and allocates nothing; a full-cluster outage logs a handful of lines, not a storm.
- **Chaos (`TestChaos`, seeded and replayable):** 3 brokers, several consumers (static and dynamic, sharing a group across two topics), continuous production with batches in all four codecs mixed in, random broker crashes, leader and coordinator moves, stalls, throttling, consumer crashes, rolling restarts, added partitions and garbage responses. Invariants: every record handled at least once, offsets strictly increasing within each ownership, commits never going backwards, memory within bounds, clean shutdown, no goroutine leaks. A 10-minute soak runs before each release.
- **Real brokers** (`//go:build integration`, Docker Compose): Kafka **2.4, 3.9, 4.0 and the latest 4.x**, plaintext and SASL\_SSL. Consume, resume, offset reset, the restart test (`docker restart kafka` mid-stream with no missing records), a 3-broker crash and recovery, and a shared group across two topics. Test data comes from the image's console producer; the consume test runs once per codec.
- **Benchmarks:** RecordBatch decode, raw versus `Typed` + `JSON`, end-to-end throughput (ns/op, allocs/op); the client comparison adds Snappy, LZ4 and Zstd workloads.
- **Always on:** `-race`, `go vet`, and a goroutine count check after `Run` returns.

## Milestones

Version 95 is built and verified; this version builds all four codecs into the core, through klauspost/compress and pierrec/lz4, so every Kafka topic decodes with no setup.

**Built and verified so far**

- Version 45: wire codec, connections, cluster metadata, fetch with byte budget, per-partition workers, classic group protocol, broker offset store, fake cluster, `Health()` and `Events()`. Committed as `5e8dbee`.
- Version 81: TLS, SASL (PLAIN, SCRAM), all codec wiring, `RetryAttempts`/`Backoff`/`OnHandlerError`, `Assignor` and `membership` interfaces, flexible-encoding primitives. Committed as `883d8dd`.
- Overnight review, committed with version 94: leader assigns every member's topic, static membership, two-phase shutdown, self-fencing, missing-topic and advertised-listener handling, public `Assignor`, config validation, committed leader epochs, quieter logging, chaos testing.
- Version 94: topic-centric API, cooperative-sticky by default, streaming decompression, `Delivery` and `CommitMode`, the metrics interface, `TimestampType`, the 2.4 floor and the real-broker matrix. Committed as `c934613`, with real-broker test fixes in `15e3f1e`. LZ4, Snappy and Zstd are not built yet.
- Version 95: budget accounting with compressed data at its decoded size, no per-record cost without metrics, handler time as the only per-record metric, one wake-up per ready partition, cancelled stuck handlers, parallel decode, the klauspost gzip recommendation, Go 1.26 minimum. Committed as `de4bcfe`.

**This version**

1. **All four codecs built in:** gzip, Snappy (xerial framing or a raw block) and Zstd through `klauspost/compress`, LZ4 frames through `pierrec/lz4`; nothing to import or configure. gzip moves from the standard library to klauspost, about 1.6 times as fast. These two modules are the core's only dependencies.
2. **`Codec` interface final:** `NewReader(src []byte) (io.Reader, error)`, safe for concurrent use. kago calls `Close` on the reader when it implements `io.Closer`, also when it stops mid-stream at `MaxBatchBytes`, so a codec can reuse its decoders.
3. **Zstd:** decoders pooled and returned on `Close`; the decode window is capped at 32 MiB, and a frame asking for more is a corrupt batch.
4. **Unsupported codecs:** only a codec ID Kafka does not define fails, with `ErrUnsupportedCodec`.
5. **Tests:** golden batches for each codec from the Java and librdkafka producers, fuzzing of each reader, the chaos test with all four codecs mixed in, a real-broker consume test per codec, and Snappy, LZ4 and Zstd cells in the client comparison benchmark.

## Open questions for review

- [ ] **Protocol version negotiation:** per-API version ranges, with Fetch as the first API to gain a newer flexible version, so a future Kafka release that raises the minimum versions does not strand kago.
- [ ] **Fetch sessions (KIP-227):** they work with the pinned Fetch v11 on every supported broker and cut request size when partitions per broker are many and mostly idle. Next version?
- [ ] **KIP-848:** when to add the second `membership` for Kafka 4.x brokers.
- [ ] **Batch handler:** shape and semantics under the per-partition model, after reviewing popular clients and Kafka's own recommendations.
- [ ] **Follower fetching (KIP-392):** keep as the first extension, or pull it in?
- [ ] **`read_committed`:** topics written by transactional producers expose aborted records under the default isolation.

## References

- [KIP-896: Remove old client protocol API versions in Kafka 4.0](https://cwiki.apache.org/confluence/display/KAFKA/KIP-896:+Remove+old+client+protocol+API+versions+in+Kafka+4.0)
- [Kafka protocol guide](https://kafka.apache.org/protocol) (request/response schemas and error codes)
- [Consumer rebalance protocol and its timeline (Kafka 4.4 docs)](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/)
- [KIP-848: The Next Generation of the Consumer Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848:+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [KIP-392: Allow consumers to fetch from closest replica](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392:+Allow+consumers+to+fetch+from+closest+replica)
- [Java `ConsumerCoordinator` source: the leader assigns every member's topics](https://apache.googlesource.com/kafka/+/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java)
- [OpenTelemetry semantic conventions for messaging metrics](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-metrics)
