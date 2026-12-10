# kago: notes for Claude

kago is a native Go Kafka consumer-group client: topic-centric (one consumer reads one topic), no dependencies in the core module, and the Kafka wire protocol implemented directly. The owner is Nia (GitHub `volnyx`). Its priorities are a robust, runnable core with modular parts, putting performance, reliability and operability ahead of feature breadth.

## Design doc and how work is versioned

- The design doc is the source of truth. It is a Claude Doc at https://claude.ai/artifact/UhVW59o5aeZ6TognYZ4QZ6. `docs/design.md` is a read-only snapshot of rev 94; its diagrams are placeholders. The code currently matches rev 94.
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

## State on 2026-12-10

- **Last commit:** `c934613`, rev 94 plus the overnight review: topic-centric API, cooperative-sticky by default, streaming decompression.
- **Uncommitted test and tooling fixes** from the first real-broker run:
  - `integration/integration_test.go`:
    - A test-side data race is fixed.
    - `TestThreeKillLeader` and `TestThreeBrokerReturns` now crash the broker with `docker kill`. `docker stop` is a controlled shutdown that moves leaders cleanly, so BrokerDown was correctly not reported.
    - New test `TestThreeStopLeaderGracefully`.
  - `docker-compose.sasl.yml` and `integration/gen-certs.sh`: the `apache/kafka` image wants its keystore under `/etc/kafka/secrets`, named by `KAFKA_SSL_KEYSTORE_FILENAME` with password files, and `KAFKA_OPTS` set when a SASL listener is advertised.
  - `docker-compose.2.4.yml`: `platform: linux/amd64`, because the Confluent 5.4 images have no arm64 build.
  - `scripts/real-tests.sh`: runs the integration matrix without the Makefile, and prints broker logs when a broker fails to start.
- **Uncommitted, new:**
  - `bench/`: the benchmark harness, a separate Go module so the core stays dependency-free.
  - `scripts/real-tests.sh`.
  - `.gitignore` entries for `/bench/results/` and `/test-results/`.
  - This file and `docs/design.md`.
- **First real-broker run** (log in `test-results/`):
  - The unit suite passed on macOS.
  - On Kafka 3.9.1, 4.0.0 and 4.4.0 every consumption scenario delivered every record. The failures were the test problems fixed above.
  - Kafka 2.4 (image platform) and SASL (broker config) never started.

## Next tasks

Done 2026-12-10 (uncommitted, awaiting Nia):
- Full real-broker matrix passes: unit, 2.4, 3.9, 4.0, 4.4, sasl, 39 tests (`test-results/real-20261210-222448.log`). Test-side fixes only; see `DEVIATIONS.md` #17.
- Benchmark ran: `bench/results/20261210-223552/summary.md`. `bench/run.sh` needed one fix (`set -e` killed it when probing a topic that didn't exist yet).
- To discuss with Nia: kago's gzip throughput is the lowest of the Go clients (267k rec/s against franz-go's 454k), at about 1.7× franz-go's CPU per record. Measured runs last only about 1 s, so `plain-512` and `small-100` are noisy.

## Open decisions for Nia (do not build these without her)

- **Startup noise.** On a fresh cluster, JoinGroup gets NOT_COORDINATOR 2–3 times while `__consumer_offsets` is created. Each time kago logs WARN "group coordinator lost" and flips Health Healthy→Unavailable for a moment.
  - The proposal is to treat NOT_COORDINATOR / COORDINATOR_NOT_AVAILABLE as a coordinator move: rediscover quietly, and only emit CoordinatorLost or change Health if rediscovery fails or exceeds a grace period. This is what the Java client does.
- **BrokerDown semantics.** BrokerDown fires only when a connection to a broker leading kago's partitions fails. A controlled shutdown usually produces none. The proposal is to say so in the doc's Events section.
- **DEVIATIONS awaiting a doc decision:** #27 streaming `Codec`, #28 `kago.record.age`, #29 `WithPartitionAttr`, #31 custom assignors always cooperative. Also #3, #9, #19, #20, #24, #25, #26, #30.
- **Open questions in the doc:** protocol version negotiation, fetch sessions (KIP-227), KIP-848 timing, batch handler, follower fetching, `read_committed`.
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
