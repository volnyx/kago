# kago

A robust, modular and scalable Kafka go client.

kago is a Kafka consumer-group client for Go, written against the standard library
only. It speaks the wire protocol directly: it joins a group, receives
partitions, fetches records and saves offsets, with at-least-once delivery by
default. It favours performance, reliability and operability over feature
breadth.

```go
c, err := kago.New(kago.Config{
	Brokers: []string{"kafka:9092"},
	GroupID: "billing",
	Topics:  []string{"orders"},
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

- **Group membership:** classic group protocol, eager rebalance, range assignor.
- **Protocol:** a hand-written codec for 11 APIs, one pinned version each,
  compatible with Kafka 2.1 through 4.x and checked with `ApiVersions` on every
  connection.
- **Connections:** at most one per broker plus one to the group coordinator,
  never one per partition.
- **Processing:** one worker per assigned partition (capped by `MaxWorkers`),
  with strict order inside each partition.
- **Memory:** bounded by a consumer-wide byte budget plus a per-partition cap,
  and fetching stays fair across partitions.
- **Recovery:** survives broker crashes, coordinator failover and full-cluster
  restarts without an application restart. `Health()` and `Events()` report
  each outage, and `ErrUnavailable` ends `Run` once the cluster has been
  unreachable for `MaxUnavailable`.
- **Offsets:** pluggable storage through `OffsetStore`, with the broker as the
  default. An offset is saved only after its handler returned nil.

## Layout

| Package | Role |
| --- | --- |
| `kago` | Public API: `Config`, `Consumer`, `Handler`, `Decoder[T]`, `Typed`, `JSON`, `Retry`, `Health`, `Events` |
| `internal/wire` | Codec, the 11 API structs, RecordBatch v2 (CRC-32C, gzip, codec registry) |
| `internal/conn` | One pipelined connection: FIFO of in-flight calls, correlation check, deadlines |
| `internal/cluster` | Metadata snapshot (`atomic.Pointer`), broker pool, coalesced refresh |
| `internal/fetch` | One fetcher per read broker, per-partition queues, FIFO byte budget |
| `internal/work` | Workers, fair scheduler, commit points, panic recovery |
| `internal/group` | Group state machine, routing, heartbeats, offset loads and saves |
| `internal/status` | Health state and the lossy event stream |
| `internal/kfake` | In-process fake Kafka cluster with fault injection (tests only) |
| `cmd/kago-meta`, `cmd/kago-tail` | Demo CLIs |

## Testing

```sh
make test            # go vet + go test -race ./... (fake cluster, no Docker)
make fuzz            # FuzzDecoder and FuzzRecordSet, 30 s each
make bench           # decode and end-to-end benchmarks
make integration     # real single-node KRaft broker in Docker (includes the restart test)
make integration-3   # three real brokers: kill a leader, stop the coordinator, broker returns
```

The design proposal is the spec. `CONFORMANCE.md` maps every section of it to
code and tests, and `DEVIATIONS.md` lists where the code departs from it.

## Demo

```sh
go run ./cmd/kago-meta -brokers localhost:9092 -topics orders -watch
go run ./cmd/kago-tail -brokers localhost:9092 -group g -v orders   # run three, watch partitions move
```
