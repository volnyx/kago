package kago

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/obs"
)

// testMetrics records every instrument call, keyed by name and the
// partition (or broker) attribute.
type testMetrics struct {
	mu       sync.Mutex
	counters map[string]int64
	gauges   map[string]float64
	hists    map[string][]float64
	units    map[string]string
	attrs    map[string]Attrs // last attribute set seen per name
}

func newTestMetrics() *testMetrics {
	return &testMetrics{counters: map[string]int64{}, gauges: map[string]float64{}, hists: map[string][]float64{},
		units: map[string]string{}, attrs: map[string]Attrs{}}
}

func key(name string, a Attrs) string {
	for _, x := range a {
		if x.Key == obs.AttrPartition || x.Key == obs.AttrBroker {
			return name + "/" + x.Value
		}
	}
	return name
}

type tmInst struct {
	m    *testMetrics
	name string
}

func (i tmInst) Add(v int64, a Attrs) {
	i.m.mu.Lock()
	defer i.m.mu.Unlock()
	i.m.counters[key(i.name, a)] += v
	i.m.counters[i.name+"/*"] += v
	i.m.attrs[i.name] = a
}
func (i tmInst) Set(v float64, a Attrs) {
	i.m.mu.Lock()
	defer i.m.mu.Unlock()
	i.m.gauges[key(i.name, a)] = v
	i.m.attrs[i.name] = a
}
func (i tmInst) Record(v float64, a Attrs) {
	i.m.mu.Lock()
	defer i.m.mu.Unlock()
	i.m.hists[i.name] = append(i.m.hists[i.name], v)
	i.m.attrs[i.name] = a
}

func (m *testMetrics) inst(name, unit string) tmInst {
	m.mu.Lock()
	m.units[name] = unit
	m.mu.Unlock()
	return tmInst{m, name}
}
func (m *testMetrics) Counter(name, unit, _ string) Counter     { return m.inst(name, unit) }
func (m *testMetrics) Gauge(name, unit, _ string) Gauge         { return m.inst(name, unit) }
func (m *testMetrics) Histogram(name, unit, _ string) Histogram { return m.inst(name, unit) }

// gauge returns a gauge's last value; part "" means the unpartitioned series.
func (m *testMetrics) gauge(name, part string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if part != "" {
		name += "/" + part
	}
	if v, ok := m.gauges[name]; ok {
		return v
	}
	return -1
}

func (m *testMetrics) counter(name string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counters[name+"/*"]
}

func (m *testMetrics) samples(name string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.hists[name])
}

// Every documented instrument is created with OpenTelemetry messaging names
// and attributes, records real activity, and the partition attribute is off
// by default.
func TestMetricsInstruments(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 2})
	produce(f, "orders", 2, 20)
	tm := newTestMetrics()
	cfg := fastConfig(f, "billing", "orders")
	cfg.Metrics = tm
	col := newCollector()
	r := start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed and committed", func() bool {
		return col.count() == 40 && f.Committed("billing", "orders", 0) == 20 && f.Committed("billing", "orders", 1) == 20
	})
	eventually(t, 5*time.Second, "gauges sampled", func() bool { return tm.gauge("kago.consumer.lag", "") == 0 && tm.gauge("kago.buffer.bytes", "") >= 0 })
	r.stop(t)
	if n := tm.counter("messaging.client.consumed.messages"); n != 40 {
		t.Fatalf("consumed counter %d, want 40", n)
	}
	for _, h := range []string{"messaging.process.duration", "messaging.client.operation.duration", "kago.commit.duration", "kago.record.age"} {
		if tm.samples(h) == 0 {
			t.Errorf("%s recorded nothing", h)
		}
	}
	if tm.counter("kago.rebalances") < 1 {
		t.Error("kago.rebalances not counted")
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	up := false
	for k, v := range tm.gauges {
		if strings.HasPrefix(k, "kago.broker.connected/") && v == 1 {
			up = true
		}
	}
	if !up {
		t.Error("kago.broker.connected never reported a reachable broker")
	}
	want := map[string]string{"messaging.client.consumed.messages": "{message}", "messaging.process.duration": "s",
		"messaging.client.operation.duration": "s", "kago.consumer.lag": "{message}", "kago.buffer.bytes": "By",
		"kago.rebalances": "{rebalance}", "kago.broker.connected": "1", "kago.commit.duration": "s", "kago.record.age": "s"}
	for name, unit := range want {
		if tm.units[name] != unit {
			t.Errorf("%s: unit %q, want %q", name, tm.units[name], unit)
		}
	}
	a := tm.attrs["messaging.client.consumed.messages"]
	got := map[string]string{}
	for _, x := range a {
		got[x.Key] = x.Value
	}
	if got["messaging.system"] != "kafka" || got["messaging.destination.name"] != "orders" || got["messaging.consumer.group.name"] != "billing" {
		t.Errorf("attributes %v", a)
	}
	if _, ok := got[obs.AttrPartition]; ok {
		t.Error("partition attribute must be opt-in")
	}
}

// Records with a zero timestamp are skipped in latency metrics; Record and
// Message carry the timestamp type.
func TestZeroTimestampsSkippedAndTimestampType(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	f.ProduceBatch("t", 0, kfake.BatchOpts{NoTimestamp: true}, kfake.Rec{Value: []byte(`1`)}, kfake.Rec{Value: []byte(`2`)})
	f.ProduceBatch("t", 0, kfake.BatchOpts{LogAppendTime: true}, kfake.Rec{Value: []byte(`3`)})
	tm := newTestMetrics()
	cfg := fastConfig(f, "g", "t")
	cfg.Metrics = tm
	var mu sync.Mutex
	var seen []Message[int]
	start(t, cfg, Typed(JSON[int](), func(_ context.Context, m Message[int]) error {
		mu.Lock()
		seen = append(seen, m)
		mu.Unlock()
		return nil
	}))
	eventually(t, 10*time.Second, "all three handled", func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) == 3 })
	mu.Lock()
	defer mu.Unlock()
	if !seen[0].Timestamp.IsZero() || !seen[1].Timestamp.IsZero() || seen[2].Timestamp.IsZero() {
		t.Fatalf("timestamps %v %v %v", seen[0].Timestamp, seen[1].Timestamp, seen[2].Timestamp)
	}
	if seen[0].TimestampType != CreateTime || seen[2].TimestampType != LogAppendTime {
		t.Fatalf("timestamp types %v %v", seen[0].TimestampType, seen[2].TimestampType)
	}
	if n := tm.samples("kago.record.age"); n != 1 {
		t.Fatalf("record age recorded %d times, want 1 (zero timestamps skipped)", n)
	}
}

// Logger nil means slog.Default(); every record carries component=kago.
func TestLoggerDefaultsAndComponent(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	f := newFake(t, 1, map[string]int32{"t": 1})
	produce(f, "t", 1, 3)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.Logger = nil
	r := start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 3 })
	r.stop(t)
	mu.Lock()
	out := buf.String()
	mu.Unlock()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) == 0 || out == "" {
		t.Fatal("nothing logged to slog.Default()")
	}
	for _, l := range lines {
		if !strings.Contains(l, "component=kago") {
			t.Fatalf("log line without component=kago: %s", l)
		}
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// The no-op metrics path allocates nothing per record.
func TestNoopMetricsZeroAlloc(t *testing.T) {
	in := obs.New(nil, "orders", "billing")
	a := in.PartitionAttrs(kt.TopicPartition{Topic: "orders", Partition: 3})
	r := kt.Record{Timestamp: time.Now()}
	now := time.Now()
	allocs := testing.AllocsPerRun(1000, func() {
		in.Handed(&r, a, now)
		in.Process.Record(0.001, a)
		in.Operation.Record(0.01, in.FetchAttrs())
		in.Lag.Set(5, a)
	})
	if allocs != 0 {
		t.Fatalf("no-op metrics allocate %v per record", allocs)
	}
}

func BenchmarkNoopMetrics(b *testing.B) {
	in := obs.New(nil, "orders", "billing")
	a := in.PartitionAttrs(kt.TopicPartition{Topic: "orders", Partition: 3})
	r := kt.Record{Timestamp: time.Now()}
	now := time.Now()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		in.Handed(&r, a, now)
		in.Process.Record(0.001, a)
	}
}

var _ = fmt.Sprint
