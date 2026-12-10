# Consumer benchmark

kago against the popular Go clients and the Java consumer, on one Docker broker.

```sh
bench/run.sh        # needs only Docker; about 30-60 minutes with the defaults
```

The report is `bench/results/<timestamp>/summary.md`, with the raw log of every run beside it.

## What is measured

Each run starts one client in a fresh consumer group. The client reads its workload's topic from the beginning and stops after the topic's record count. Its handler only counts records and bytes.

| column | meaning |
|---|---|
| records/s, MiB/s | steady state, from the first record to the last; Java: from partition assignment to the last record (`fetch.*` of `kafka-consumer-perf-test`) |
| spread | (max − min) / median of records/s over the repetitions |
| total s | process start to last record, group join included; Java includes JVM start-up |
| CPU s per 1M records | user + system CPU of the whole process (GNU `time`) |
| max RSS | peak resident memory (GNU `time`) |

Workloads (`WORKLOADS`, `name:records:bytes:compression`):

- `plain-512`: 2M × 512 B, uncompressed.
- `small-100`: 5M × 100 B, uncompressed. This stresses per-record overhead.
- `gzip-512`: 1M × 512 B, gzip.

Payloads are JSON-like lines with random padding, 20,000 distinct lines per size.

## Keeping it as fair as one laptop allows

- **Same image and libc.** Every client runs in the same image (Ubuntu 24.04, glibc), started the same way.
- **Same limits.** Each client gets `--cpus 2 --memory 2g` (`CLIENT_CPUS`, `CLIENT_MEM`). `GOMAXPROCS` is set to match.
- **Broker isolation.** The broker gets its own CPU limit (`BROKER_CPUS`, 2). Clients run one at a time.
- **Shared network path.** The broker is reachable only on the compose network, so every client crosses the same network hop.
- **Warm-up.** One warm-up pass (rep 0, not reported) fills the page cache.
- **Ordering.** The client order rotates each repetition. Reported numbers are medians over `REPS` (3).
- **Defaults only.** Every client runs on its defaults, changed only to read from the earliest offset. The exact settings are in `client_kago.go` and `client_thirdparty.go`. Sarama is set to protocol version 2.8. Library versions are listed in `env.txt`.

## Known limits

- **Shared machine.** Broker and client share one machine and Docker's VM. Absolute numbers are laptop numbers; compare the ratios.
- **Single broker, no replication, no TLS.** The measurement is client overhead, not cluster behaviour.
- **No LZ4, Snappy or Zstd.** kago cannot decode them yet, so the compressed workload uses gzip only.
- **Java's two clocks.** Java's steady-state clock starts at assignment, slightly before its first record. This counts slightly against Java. Its "total" includes JVM start-up, which counts against it more.
- **Clients do different amounts of work per record.** Some do more by design: kago hands each record to a per-partition worker, while franz-go's poll loop hands back whole batches.
