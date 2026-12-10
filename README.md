# kago

A robust, modular and scalable Kafka go client.

kago is a topic-centric Kafka consumer-group client for Go: one consumer
reads one topic. It is written against the standard library (the design adds
two compression libraries; see below) and speaks the wire protocol directly:
it joins a group, receives
partitions, fetches records and saves offsets, with at-least-once delivery by
default. It favours performance, reliability and operability over feature
breadth.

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

## What it does

- **Group membership:** classic group protocol with cooperative-sticky
  rebalancing by default (subscription v1 with owned partitions; only
  partitions that move are revoked, over two short rounds), eager range via
  `kago.Range()`, opt-in static membership, and a public `Assignor`. Two
  topics means two consumers; they can share a group ID.
- **Protocol:** a hand-written codec for 13 APIs, one pinned version each,
  compatible with Kafka 2.4 through 4.x and checked with `ApiVersions` on every
  connection. Flexible-encoding primitives (compact fields, tagged fields) are
  in place for later protocol versions.
- **Security:** TLS (`Config.TLS`, server name set per broker, client
  certificates) and SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512
  (`Config.SASL`), re-authenticating before a KIP-368 session expires. Other
  mechanisms implement the `SASL` interface.
- **Connections:** at most one per broker plus one to the group coordinator,
  never one per partition.
- **Processing:** one worker per assigned partition (capped by `MaxWorkers`),
  with strict order inside each partition. A failed handler is retried
  (`RetryAttempts`, at least once; optional `Backoff`), every failure is
  logged, then `OnHandlerError` decides: stop `Run` (default), or drop the
  record (`kago.Drop`) or send it to a dead-letter queue.
- **Memory:** bounded by a consumer-wide byte budget plus a per-partition cap,
  and fetching stays fair across partitions.
- **Recovery:** survives broker crashes, coordinator failover and full-cluster
  restarts without an application restart. `Health()` and `Events()` report
  each outage, and `ErrUnavailable` ends `Run` once the cluster has been
  unreachable for `MaxUnavailable`.
- **Offsets:** pluggable storage through `OffsetStore`, with the broker as the
  default. `Delivery` is `AtLeastOnce` (default: an offset is saveable once
  its handler returned nil) or a soft `AtMostOnce` (saveable on handoff, no
  retries); `CommitMode` is `Periodic` (every `CommitInterval`) or `Instant`
  (per partition, per batch, blocking only that partition).
- **Observability:** a small `Metrics` interface (no-op by default, zero
  allocations) with OpenTelemetry messaging names; lag and buffered bytes are
  metrics, not health. Logs go through `log/slog` (`slog.Default()` unless
  `Config.Logger` is set), every record tagged `component=kago`.
- **Compression:** decompression is streamed record by record; past
  `MaxBatchBytes` (32 MiB) the records so far are delivered and the next Fetch
  continues inside the batch, so a huge batch is never an error. Only a single
  record larger than `MaxBufferedBytes` is. gzip is built in. Snappy, LZ4 and Zstd each have a codec
  file (`internal/wire/codec_*.go`) that the design backs with
  `github.com/klauspost/compress` and `github.com/pierrec/lz4/v4`; this build
  was made without network access, so those three report `ErrUnsupportedCodec`
  until the modules are added. `RegisterCodec` replaces any codec.

## Layout

| Package | Role |
| --- | --- |
| `kago` | Public API: `Config`, `Consumer`, `Handler`, `Decoder[T]`, `Typed`, `JSON`, `Drop`, `SASL`, `Health`, `Events` |
| `internal/wire` | Codec (with flexible-encoding primitives), the 13 API structs, RecordBatch v2 (CRC-32C), one file per compression codec |
| `internal/conn` | One pipelined connection: FIFO of in-flight calls, correlation check, deadlines, TLS, SASL, KIP-368 re-authentication |
| `internal/sasl` | PLAIN and SCRAM-SHA-256/512 (client, plus a SCRAM server for the fake cluster) |
| `internal/cluster` | Metadata snapshot (`atomic.Pointer`), broker pool, coalesced refresh |
| `internal/fetch` | One fetcher per read broker, per-partition queues, FIFO byte budget |
| `internal/work` | Workers, fair scheduler, commit points, panic recovery |
| `internal/group` | Group state machine, `Assignor` and `membership` interfaces, routing, heartbeats, offset loads and saves |
| `internal/status` | Health state and the lossy event stream |
| `internal/obs` | The metrics interface, the no-op default and kago's instruments |
| `internal/kfake` | In-process fake Kafka cluster with TLS, SASL and fault injection (tests only) |
| `cmd/kago-meta`, `cmd/kago-tail` | Demo CLIs |

## Testing

```sh
make test            # go vet + go test -race ./... (fake cluster, no Docker)
make fuzz            # FuzzDecoder, FuzzRecordSet, FuzzFlexible and FuzzStreamDecoder, 30 s each
make bench           # decode and end-to-end benchmarks
make integration     # real single-node KRaft broker in Docker (includes the restart test)
make integration-3   # three real brokers: kill a leader, stop the coordinator, broker returns
make integration-sasl # SASL_SSL listener: TLS + SCRAM-SHA-512 and PLAIN end to end
make integration-matrix # Kafka 2.4 (floor), 3.9, 4.0 and 4.4 (latest 4.x), plus SASL_SSL
```

The design proposal is the spec. `CONFORMANCE.md` maps every section of it to
code and tests, and `DEVIATIONS.md` lists where the code departs from it.

## Demo

```sh
go run ./cmd/kago-meta -brokers localhost:9092 -topics orders -watch
go run ./cmd/kago-tail -brokers localhost:9092 -group g -v orders   # run three, watch partitions move
```

## Metrics adapters

kago ships no adapter; each is a few lines. OpenTelemetry:

```go
type otelMetrics struct{ m metric.Meter }

func (o otelMetrics) Counter(name, unit, desc string) kago.Counter {
	c, _ := o.m.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
	return otelCounter{c}
}
func (o otelMetrics) Gauge(name, unit, desc string) kago.Gauge {
	g, _ := o.m.Float64Gauge(name, metric.WithUnit(unit), metric.WithDescription(desc))
	return otelGauge{g}
}
func (o otelMetrics) Histogram(name, unit, desc string) kago.Histogram {
	h, _ := o.m.Float64Histogram(name, metric.WithUnit(unit), metric.WithDescription(desc))
	return otelHist{h}
}

type otelCounter struct{ c metric.Int64Counter }
type otelGauge struct{ g metric.Float64Gauge }
type otelHist struct{ h metric.Float64Histogram }

func kv(a kago.Attrs) metric.MeasurementOption {
	s := make([]attribute.KeyValue, len(a))
	for i, x := range a {
		s[i] = attribute.String(x.Key, x.Value)
	}
	return metric.WithAttributes(s...)
}
func (c otelCounter) Add(v int64, a kago.Attrs)   { c.c.Add(context.Background(), v, kv(a)) }
func (g otelGauge) Set(v float64, a kago.Attrs)   { g.g.Record(context.Background(), v, kv(a)) }
func (h otelHist) Record(v float64, a kago.Attrs) { h.h.Record(context.Background(), v, kv(a)) }
```

Prometheus (`client_golang`): map each instrument to a `CounterVec`,
`GaugeVec` or `HistogramVec` whose label names are the attribute keys (with
dots replaced by underscores), and call `With(labels).Add/Set/Observe`. Cache
the labelled child per `Attrs` slice if allocation matters; kago builds each
slice once per partition or broker. Wrap with `kago.WithPartitionAttr` to get
per-partition series.
