# kago

A native Go Kafka consumer-group client. One consumer reads one topic, with
at-least-once delivery by default. kago speaks the wire protocol directly;
its only dependencies are `klauspost/compress` and `pierrec/lz4`, for the
compression codecs.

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

- **Groups:** cooperative-sticky by default; eager range through
  `kago.Range()`; opt-in static membership; custom `Assignor`s run under the
  cooperative protocol, so a plan can never double-process a partition. Two
  topics means two consumers, which may share a group ID.
- **Protocol:** 13 APIs, one pinned version each, for Kafka 2.4 through 4.x,
  checked against `ApiVersions` on every connection.
- **Security:** TLS and SASL PLAIN, SCRAM-SHA-256/512, with KIP-368
  re-authentication. Other mechanisms implement `SASL`.
- **Connections:** one per broker plus one to the coordinator, whatever the
  partition count.
- **Processing:** one worker per assigned partition (capped by `MaxWorkers`),
  in order within a partition. A failed handler is retried (`RetryAttempts`,
  `Backoff`), every failure is logged, then `OnHandlerError` stops `Run`
  (default), drops the record (`kago.Drop`) or sends it elsewhere.
- **Memory:** one byte budget for the consumer plus a per-partition cap;
  compressed data counts at its decoded size.
- **Compression:** gzip, Snappy (xerial or raw), LZ4 and Zstd, built in and
  streamed. Past `MaxBatchBytes` the records so far are delivered and the next
  Fetch continues inside the batch, so an oversized batch is never an error.
  `RegisterCodec` replaces a codec.
- **Recovery:** broker crashes, coordinator moves and full-cluster restarts
  heal without restarting the application. `Health()` and `Events()` show each
  outage; `Run` returns `ErrUnavailable` after `MaxUnavailable` with nothing
  fetched.
- **Offsets:** `OffsetStore` is pluggable (the broker by default). `Delivery`
  is `AtLeastOnce` or a soft `AtMostOnce`; `CommitMode` is `Periodic` or
  `Instant` (per partition, per batch).
- **Observability:** a small `Metrics` interface with OpenTelemetry messaging
  names, free when unset; `log/slog` with `component=kago` on every record.

## Layout

| Package | Role |
| --- | --- |
| `kago` | Public API |
| `internal/wire` | Protocol codec, the 13 API structs, RecordBatch v2, compression codecs |
| `internal/conn` | One pipelined connection: TLS, SASL, re-authentication |
| `internal/sasl` | PLAIN and SCRAM (plus a SCRAM server for the fake cluster) |
| `internal/cluster` | Metadata snapshot and broker pool |
| `internal/fetch` | One fetcher per broker, per-partition queues, byte budget |
| `internal/work` | Workers, fair scheduling, commit points, panic recovery |
| `internal/group` | Group state machine, assignors, heartbeats, offset loads and saves |
| `internal/status` | Health and the lossy event stream |
| `internal/obs` | Metrics interface, no-op default, kago's instruments |
| `internal/kt` | Value types shared with the public package |
| `internal/backoff` | Jittered exponential backoff |
| `internal/kfake` | In-process fake cluster with TLS, SASL and fault injection (tests) |
| `internal/codectest` | Producer-style compression for tests |
| `cmd/kago-meta`, `cmd/kago-tail` | Demo CLIs |

## Testing

```sh
go test -race ./...                                   # unit and end-to-end, fake cluster, no Docker
KAGO_CHAOS_SEED=42 go test -race -run '^TestChaos$' . # replay a chaos run; -chaos.duration 10m soaks
go test -run '^$' -fuzz FuzzCodecs ./internal/wire    # also FuzzDecoder, FuzzRecordSet, FuzzFlexible, FuzzStreamDecoder
go test -run '^$' -bench=. . ./internal/wire          # decode and end-to-end benchmarks
scripts/real-tests.sh                                 # Docker: Kafka 2.4, 3.9, 4.0, 4.4 and SASL_SSL
bench/run.sh                                          # Docker: client comparison
```

`docs/design.md` is a snapshot of the design doc, which is the spec.

## Demo

```sh
go run ./cmd/kago-meta -brokers localhost:9092 -topics orders -watch
go run ./cmd/kago-tail -brokers localhost:9092 -group g -v orders   # run three, watch partitions move
```

## Metrics adapters

kago ships none; each is a few lines. OpenTelemetry:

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

Prometheus: map each instrument to a `CounterVec`, `GaugeVec` or
`HistogramVec` labelled by the attribute keys (dots become underscores). kago
builds each `Attrs` slice once per partition or broker, so cache the labelled
child per slice. `kago.WithPartitionAttr` adds per-partition series.
