package main

import (
	"context"
	"io"
	"log/slog"
	"math"
	"os"
	"sync/atomic"

	"github.com/volnyx/kago"
)

func init() { clients["kago"] = runKago }

// runKago uses kago's defaults: cooperative-sticky, one worker per partition,
// 64 MiB buffer budget, periodic commits every 5 s.
func runKago(ctx context.Context, o opts, c *counters) error {
	cfg := kago.Config{
		Brokers: o.brokers,
		GroupID: o.group,
		Topic:   o.topic,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	switch os.Getenv("KAGO_BENCH_METRICS") {
	case "1":
		cfg.Metrics = benchMetrics{} // the cheapest real adapter: atomics only
	case "sharded":
		// One series per partition, as a Prometheus or OTel adapter keeps
		// with the partition attribute on: no two workers share a counter.
		cfg.Metrics = kago.WithPartitionAttr(shardedMetrics{})
	}
	cons, err := kago.New(cfg, kago.HandlerFunc(func(_ context.Context, r kago.Record) error {
		c.add(r.Partition, len(r.Value))
		return nil
	}))
	if err != nil {
		return err
	}
	return cons.Run(ctx)
}

// benchMetrics is a minimal in-memory metrics adapter (atomic sums), used to
// measure kago's own per-record cost with metrics on. A real exporter (OTel,
// Prometheus) costs more per call.
type benchMetrics struct{}

func (benchMetrics) Counter(string, string, string) kago.Counter     { return &benchSum{} }
func (benchMetrics) Gauge(string, string, string) kago.Gauge         { return &benchSum{} }
func (benchMetrics) Histogram(string, string, string) kago.Histogram { return &benchSum{} }

type benchSum struct{ n, bits atomic.Uint64 }

func (s *benchSum) Add(v int64, _ kago.Attrs)   { s.n.Add(uint64(v)) }
func (s *benchSum) Set(v float64, _ kago.Attrs) { s.bits.Store(math.Float64bits(v)) }
func (s *benchSum) Record(v float64, _ kago.Attrs) {
	s.n.Add(1)
	s.bits.Add(uint64(v * 1e9)) // nanoseconds, summed
}

// shardedMetrics is benchMetrics with one cache-line-padded sum per series,
// chosen by the partition attribute (a cheap hash of its value, as a real
// adapter looks up a series by label values).
type shardedMetrics struct{}

func (shardedMetrics) Counter(string, string, string) kago.Counter     { return &shardedSum{} }
func (shardedMetrics) Gauge(string, string, string) kago.Gauge         { return &shardedSum{} }
func (shardedMetrics) Histogram(string, string, string) kago.Histogram { return &shardedSum{} }

type paddedSum struct {
	benchSum
	_ [48]byte // one cache line per shard
}

type shardedSum struct{ shards [64]paddedSum }

func (s *shardedSum) shard(a kago.Attrs) *benchSum {
	var h uint32 = 2166136261
	if n := len(a); n > 0 {
		v := a[n-1].Value // the partition attribute is last
		for i := 0; i < len(v); i++ {
			h = (h ^ uint32(v[i])) * 16777619
		}
	}
	return &s.shards[h%64].benchSum
}

func (s *shardedSum) Add(v int64, a kago.Attrs)      { s.shard(a).Add(v, a) }
func (s *shardedSum) Set(v float64, a kago.Attrs)    { s.shard(a).Set(v, a) }
func (s *shardedSum) Record(v float64, a kago.Attrs) { s.shard(a).Record(v, a) }
