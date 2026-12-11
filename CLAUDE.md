# kago: notes for Claude

kago is a native Go Kafka consumer-group client: topic-centric (one consumer reads one topic), a core module whose only dependencies are `klauspost/compress` and `pierrec/lz4` (for the compression codecs), and the Kafka wire protocol implemented directly. The owner is Nia (GitHub `volnyx`). Its priorities are a robust, runnable core with modular parts, putting performance, reliability and operability ahead of feature breadth.

## Design doc and how work is versioned

- The design doc is the source of truth. It is a Claude Doc at https://claude.ai/artifact/UhVW59o5aeZ6TognYZ4QZ6. `docs/design.md` is a read-only snapshot of rev 136 (version 96); its diagrams are placeholders. The code currently matches rev 136.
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
- Discussion notes, findings and decisions in progress go in `.notes/` (gitignored), never in committed files.
- Commit only when Nia asks, or as the last step of a confirmed version. Never push, rewrite history or force anything.
- Commit trailer used so far:

  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  ```

## Ongoing work and discussion

Current state, next tasks and open decisions for Nia live in `.notes/` at the repo root. It is gitignored, so discussion never lands in the remote repo. Read `.notes/status.md` at the start of a session, and keep discussion context there, not in committed files.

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
