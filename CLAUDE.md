# kago: notes for Claude

kago is a native Go Kafka consumer-group client: topic-centric (one consumer reads one topic), no dependencies in the core module, and the Kafka wire protocol implemented directly. The owner is Nia (GitHub `volnyx`). Its priorities are a robust, runnable core with modular parts, putting performance, reliability and operability ahead of feature breadth.

## Design doc and how work is versioned

- The design doc is the source of truth. It is a Claude Doc at https://claude.ai/artifact/UhVW59o5aeZ6TognYZ4QZ6. `docs/design.md` is a read-only snapshot of rev 116 (version 95); its diagrams are placeholders. The code currently matches rev 116.
- Every version goes through the same cycle:
  1. Nia confirms a doc version.
  2. The code is built from that doc only.
  3. The build is verified.
  4. It is committed.
  5. Nia pushes.
- A build must never be ahead of, or out of line with, the doc. If a change needs a design decision, raise it with Nia and do not build it on a guess.
- When Nia is debating or discussing, do not edit the design or the code. Discuss until a decision is made.
- If Nia seems to forget to confirm a version, ask her. Builds take a while, so the loop should keep moving.
- Where the code differs from the doc, it is recorded in `DEVIATIONS.md`. Entries marked "doc decision" or "doc should change" wait for Nia.
- Commit only when Nia asks, or as the last step of a confirmed version. Never push, rewrite history or force anything.
- Commit trailer used so far:

  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  ```

## State on 2026-12-11

- **Last commit:** version 95 (doc rev 116), the new baseline. It adds:
  - budget accounting fixes, with compressed data counted at decoded size within `MaxBufferedBytes`;
  - a zero-cost per-record path when no metrics are set;
  - handler time as the only per-record metric, with `kago.record.age` removed;
  - one worker wake-up per newly ready partition;
  - stuck handlers cancelled at `RebalanceTimeout` (option D);
  - parallel decode;
  - the klauspost gzip recommendation;
  - Go 1.26 minimum.
- **Verified before the commit:**
  - gofmt, vet (with and without `-tags integration`), the race suite, chaos seeds 11–111 and fuzzing;
  - the real-broker matrix (`test-results/real-20261211-145650.log`);
  - the full benchmark grid: `bench/results/rev95-final-20261211-132443/REPORT.md`, with 41 labelled `p|cpu|workload` combinations.
- **Benchmark clients added in this version:** `kago-kp`, metrics on/off for every client, `franz-gpp` (goroutine per partition), `franz-exact` (kago's per-record guards plus exact commit marks), and a `-trace` flag. "Cores" is measured over the steady window.

## Next tasks

- **Rev 96, decided (see memory):** a companion module `github.com/volnyx/kago/codec` for gzip (klauspost), Snappy, LZ4 and Zstd, so the core stays dependency-free. Doc first: the "all four codecs built in" text, the trade-off row, and the `ErrUnsupportedCodec` message.
- **From the rev 95 report, to discuss:**
  - `gzip-4k` on 2–4 cores: kafka-go is 10–23% ahead of `kago-kp`, which uses about 2.9 of 4 cores. Unverified hypothesis: fetch and decode don't overlap.
  - `p1` uncompressed is about 2× slower at `cpu2`/`cpu4` than at `cpu1` for every client. Probably the environment; rerun in a different order.
- **Known flaky:** `TestOffsetStoreSavesOnRevokeAndShutdownWithGenerationFencing` fails about 4 in 60 runs.

## Open decisions for Nia (do not build these without her)

- **Startup noise.** On a fresh cluster, JoinGroup gets NOT_COORDINATOR 2–3 times while `__consumer_offsets` is created. Each time kago logs WARN "group coordinator lost" and flips Health Healthy→Unavailable for a moment.
  - The proposal is to treat NOT_COORDINATOR / COORDINATOR_NOT_AVAILABLE as a coordinator move: rediscover quietly, and only emit CoordinatorLost or change Health if rediscovery fails or exceeds a grace period. This is what the Java client does.
- **BrokerDown semantics.** BrokerDown fires only when a connection to a broker leading kago's partitions fails. A controlled shutdown usually produces none. The proposal is to say so in the doc's Events section.
- **DEVIATIONS awaiting a doc decision:** #27 streaming `Codec`, #29 `WithPartitionAttr`, #31 custom assignors always cooperative. Also #3, #9, #19, #20, #24, #25, #26, #30.
- **Open questions in the doc:** protocol version negotiation, fetch sessions (KIP-227), KIP-848 timing, batch handler, follower fetching, `read_committed`.
- **Prefetch thresholds (raised 2026-12-11).** The buffer caps are fixed byte amounts: `MaxBufferedBytes` 64 MiB for the consumer and `MaxBufferedPerPartition` 4 MiB. They don't depend on how fast handlers drain.
  - With a slow handler (2 ms sleep, 12 partitions), kago keeps about 48 MiB queued, roughly 16 s of work per partition. RSS was 132 MiB against franz-go's 76. Buffered data that is never handled before a stop or a revoke is fetched again.
  - Nia wants the defaults reviewed. One idea is a cap based on drain rate or time instead of bytes. Not decided.
- **Per-record cost levers (2026-12-11).** On `p12|cpu2`, kago uses about 50 ns more CPU per record than plain franz-go.
  - The minimal check (`bench/results/rev95-guarded-*`) gave franz-go kago's per-record wrapping: value copy, `kago.Handler` call, retry loop, panic recovery, call-counter atomics. That alone took franz-go from 0.16 to 0.18 µs per record (small-100) and from 0.32 to 0.37 (plain-512).
  - Adding franz-go's exact commit marks (`MarkCommitRecords`) made it 0.28 and 0.42, against kago's 0.21 and 0.40, plus 2 allocations per record.
  - Levers to decide on:
    - an opt-in batch handler, already an open question in the doc;
    - one store instead of two adds on the call counter, about 5 ns.
- **Long handlers:** kago beats franz-go's default serial poll loop by about 2× (10 µs spin). It ties franz-go with a goroutine per partition. Its advantage there is getting that without extra code, plus exact commits and stuck detection.
- **Known gap:** Snappy, LZ4 and Zstd are not decoded (`ErrUnsupportedCodec`). The planned libraries are `klauspost/compress` and `pierrec/lz4`. Adding them changes the core's dependency stance, which is part of rev 94 item 7.

## Working rules

- **Checks for any code change:**
  - `gofmt -l .` must print nothing.
  - `go vet ./...` must pass, also with `-tags integration`.
  - `go test -race -count=1 ./...` must pass.
  - For changes in group, fetch or work, also run the seeded chaos test: `go test -race -run TestChaos .` (replay a run with `KAGO_CHAOS_SEED`).
- **Makefile targets:** `test`, `fuzz`, `bench`, `cover`, `integration*`. `scripts/real-tests.sh` mirrors the integration targets.
- **Logging:** kago logs through `slog`, with `component=kago` on every record.
- **Credentials:** never put tokens or passwords in chat or in commits. The test credentials in the compose files and `gen-certs.sh` are throwaway.
- **Layout:**
  - `kago.go`: the public API.
  - `internal/wire`: protocol.
  - `conn`, `cluster`: network and metadata.
  - `group`: membership and assignors.
  - `fetch`: fetchers and backpressure.
  - `work`: the per-partition worker pool.
  - `kfake`: in-process fake cluster with fault injection.
  - `sasl`, `status`, `obs`, `backoff`, `kt`.
  - `cmd/kago-meta` and `cmd/kago-tail`: CLIs.
  - `integration/`: real-broker tests behind `//go:build integration`.
