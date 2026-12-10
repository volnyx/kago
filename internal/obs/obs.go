// Package obs holds kago's metrics interface, the no-op default and the
// instruments kago records. Instruments are created once per consumer; the hot
// path passes attribute slices built once per partition or broker, so
// recording allocates nothing.
package obs

import (
	"strconv"
	"time"

	"github.com/volnyx/kago/internal/kt"
)

// Metrics creates instruments. Plug in OpenTelemetry, Prometheus or anything
// else by implementing it; kago ships no adapter.
type Metrics interface {
	Counter(name, unit, desc string) Counter
	Gauge(name, unit, desc string) Gauge
	Histogram(name, unit, desc string) Histogram
}

// Counter adds to a monotonic sum.
type Counter interface{ Add(v int64, a Attrs) }

// Gauge records the current value.
type Gauge interface{ Set(v float64, a Attrs) }

// Histogram records a distribution.
type Histogram interface{ Record(v float64, a Attrs) }

// Attrs is a set of attributes, built once and reused.
type Attrs []Attr

// Attr is one attribute.
type Attr struct{ Key, Value string }

// Nop is the default Metrics: every instrument does nothing.
type Nop struct{}

func (Nop) Counter(string, string, string) Counter     { return nop{} }
func (Nop) Gauge(string, string, string) Gauge         { return nop{} }
func (Nop) Histogram(string, string, string) Histogram { return nop{} }

type nop struct{}

func (nop) Add(int64, Attrs)      {}
func (nop) Set(float64, Attrs)    {}
func (nop) Record(float64, Attrs) {}

// PartitionMetrics is implemented by a Metrics that wants the partition
// attribute (messaging.destination.partition.id) on per-partition
// instruments. It is off by default to bound cardinality.
type PartitionMetrics interface {
	Metrics
	PartitionAttr() bool
}

// Instrument names. OpenTelemetry messaging conventions where they exist
// (semconv v1.27.0, still in development, hence pinned); kago internals carry
// a kago. prefix.
const (
	NameConsumed  = "messaging.client.consumed.messages"
	NameProcess   = "messaging.process.duration"
	NameOperation = "messaging.client.operation.duration"
	NameLag       = "kago.consumer.lag"
	NameBuffer    = "kago.buffer.bytes"
	NameRebalance = "kago.rebalances"
	NameBroker    = "kago.broker.connected"
	NameCommit    = "kago.commit.duration"
	NameAge       = "kago.record.age"
)

// Attribute keys.
const (
	AttrSystem      = "messaging.system"
	AttrDestination = "messaging.destination.name"
	AttrGroup       = "messaging.consumer.group.name"
	AttrPartition   = "messaging.destination.partition.id"
	AttrOperation   = "messaging.operation.name"
	AttrBroker      = "kago.broker.id"
)

// Instruments are kago's metrics for one consumer.
type Instruments struct {
	Consumed   Counter
	Process    Histogram
	Operation  Histogram
	Lag        Gauge
	Buffer     Gauge
	Rebalances Counter
	Broker     Gauge
	Commit     Histogram
	Age        Histogram

	base      Attrs // system, destination, group
	partition bool
	fetchOp   Attrs
}

// New creates every instrument once. A nil m means Nop.
func New(m Metrics, topic, group string) *Instruments {
	if m == nil {
		m = Nop{}
	}
	in := &Instruments{
		Consumed:   m.Counter(NameConsumed, "{message}", "Records handed to the handler"),
		Process:    m.Histogram(NameProcess, "s", "Duration of one Handle call, retries included"),
		Operation:  m.Histogram(NameOperation, "s", "Duration of one Fetch round trip"),
		Lag:        m.Gauge(NameLag, "{message}", "Latest high watermark minus the next offset to process"),
		Buffer:     m.Gauge(NameBuffer, "By", "Fetched bytes held in memory, not yet handed to a handler"),
		Rebalances: m.Counter(NameRebalance, "{rebalance}", "Completed joins (each rebalance round)"),
		Broker:     m.Gauge(NameBroker, "1", "1 while the read broker is reachable, 0 while not"),
		Commit:     m.Histogram(NameCommit, "s", "Duration of one offset save"),
		Age:        m.Histogram(NameAge, "s", "Time from the record's timestamp to its handoff (zero timestamps skipped)"),
		base:       Attrs{{AttrSystem, "kafka"}, {AttrDestination, topic}, {AttrGroup, group}},
	}
	if pm, ok := m.(PartitionMetrics); ok {
		in.partition = pm.PartitionAttr()
	}
	in.fetchOp = append(append(Attrs(nil), in.base...), Attr{AttrOperation, "fetch"})
	return in
}

// Base returns the consumer-wide attributes.
func (in *Instruments) Base() Attrs { return in.base }

// PartitionAttrs returns the attributes for per-partition instruments: the
// base set, plus the partition when opted in. Build once per partition.
func (in *Instruments) PartitionAttrs(tp kt.TopicPartition) Attrs {
	if !in.partition {
		return in.base
	}
	return append(append(Attrs(nil), in.base...), Attr{AttrPartition, strconv.Itoa(int(tp.Partition))})
}

// PerPartition reports whether lag is recorded per partition (otherwise as one total).
func (in *Instruments) PerPartition() bool { return in.partition }

// BrokerAttrs returns the attributes for one broker.
func (in *Instruments) BrokerAttrs(id int32) Attrs {
	return append(append(Attrs(nil), in.base...), Attr{AttrBroker, strconv.Itoa(int(id))})
}

// FetchAttrs returns the attributes of a Fetch operation.
func (in *Instruments) FetchAttrs() Attrs { return in.fetchOp }

// Handed records one record handed to the handler: the consumed counter and,
// unless the timestamp is zero, its age.
func (in *Instruments) Handed(r *kt.Record, a Attrs, now time.Time) {
	in.Consumed.Add(1, a)
	if !r.Timestamp.IsZero() {
		in.Age.Record(now.Sub(r.Timestamp).Seconds(), a)
	}
}
