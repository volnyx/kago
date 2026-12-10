// Package kt holds the small value types shared by kago's internal packages
// and re-exported by the public kago package.
package kt

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// TopicPartition names one partition of one topic.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func (tp TopicPartition) String() string { return fmt.Sprintf("%s-%d", tp.Topic, tp.Partition) }

// Header is one record header.
type Header struct {
	Key   string
	Value []byte
}

// Record is one consumed record. Key and Value alias the fetch buffer.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time // zero when the producer set none (-1 on the wire)
	// TimestampType says who set Timestamp: the producer (CreateTime) or the
	// broker when it appended the batch (LogAppendTime).
	TimestampType TimestampType
}

// TimestampType says where a record's timestamp came from.
type TimestampType int8

const (
	CreateTime    TimestampType = iota // set by the producer
	LogAppendTime                      // set by the broker (topic message.timestamp.type=LogAppendTime)
)

func (t TimestampType) String() string {
	switch t {
	case CreateTime:
		return "CreateTime"
	case LogAppendTime:
		return "LogAppendTime"
	}
	return fmt.Sprintf("TimestampType(%d)", int(t))
}

// Generation identifies one membership generation of one member.
type Generation struct {
	ID       int32
	MemberID string
}

// OffsetStore loads and saves consumed offsets.
type OffsetStore interface {
	// Load returns start offsets; a partition missing from the map falls back to StartOffset.
	Load(ctx context.Context, tps []TopicPartition) (map[TopicPartition]int64, error)
	// Save persists consumed offsets. gen lets a store reject writes from a stale member.
	Save(ctx context.Context, gen Generation, offsets map[TopicPartition]int64) error
}

// SASL authenticates one connection. kago calls Begin once per connection
// (and again on every KIP-368 re-authentication).
type SASL interface {
	Mechanism() string // "PLAIN", "SCRAM-SHA-512", ...
	Begin(ctx context.Context) (SASLSession, error)
}

// SASLSession is one authentication exchange.
type SASLSession interface {
	// Step takes the server's challenge (nil at first) and returns the next
	// token. done reports that the exchange is complete on the client side; a
	// non-nil token returned with done is still sent.
	Step(challenge []byte) (token []byte, done bool, err error)
}

// State is the consumer's overall health.
type State int

const (
	Healthy State = iota
	Degraded
	Unavailable
)

func (s State) String() string {
	switch s {
	case Healthy:
		return "Healthy"
	case Degraded:
		return "Degraded"
	case Unavailable:
		return "Unavailable"
	}
	return fmt.Sprintf("State(%d)", int(s))
}

// Health answers one question, for readiness probes: can this consumer do
// its work? Lag and buffered bytes are metrics, not health.
type Health struct {
	State       State
	Since       time.Time
	Coordinator bool             // reachable
	Brokers     map[int32]bool   // reachable, per read broker
	Parked      []TopicPartition // owned, but no leader yet
	Missing     bool             // the topic does not exist (yet)
}

// EventKind says what changed.
type EventKind int

const (
	BrokerDown EventKind = iota + 1
	BrokerUp
	CoordinatorLost
	CoordinatorFound
	PartitionsParked
	Rebalanced
	OffsetReset
	HandlerTimeout
	EventsDropped
	MembershipLost        // no heartbeat succeeded for SessionTimeout: partitions released
	TopicMissing          // a subscribed topic does not exist (yet)
	AdvertisedUnreachable // a broker's advertised address cannot be dialled
)

func (k EventKind) String() string {
	switch k {
	case BrokerDown:
		return "BrokerDown"
	case BrokerUp:
		return "BrokerUp"
	case CoordinatorLost:
		return "CoordinatorLost"
	case CoordinatorFound:
		return "CoordinatorFound"
	case PartitionsParked:
		return "PartitionsParked"
	case Rebalanced:
		return "Rebalanced"
	case OffsetReset:
		return "OffsetReset"
	case HandlerTimeout:
		return "HandlerTimeout"
	case EventsDropped:
		return "EventsDropped"
	case MembershipLost:
		return "MembershipLost"
	case TopicMissing:
		return "TopicMissing"
	case AdvertisedUnreachable:
		return "AdvertisedUnreachable"
	}
	return fmt.Sprintf("EventKind(%d)", int(k))
}

// Event reports one change in the consumer's state.
type Event struct {
	Kind       EventKind
	Time       time.Time
	Broker     int32 // set for BrokerDown/BrokerUp; -1 otherwise
	Partitions []TopicPartition
	Err        error
}

// ErrUnavailable is returned by Run once nothing could be fetched for MaxUnavailable.
var ErrUnavailable = errors.New("kago: cluster unavailable")

// Error is a fatal Kafka error. It carries the Kafka error code.
type Error struct {
	Code int16  // Kafka error code
	Name string // Kafka error name, e.g. GROUP_AUTHORIZATION_FAILED
	Op   string // what kago was doing, e.g. "JoinGroup"
	Msg  string // extra detail, may be empty
}

func (e *Error) Error() string {
	s := "kago: " + e.Name
	if e.Op != "" {
		s = "kago: " + e.Op + ": " + e.Name
	}
	if e.Msg != "" {
		s += ": " + e.Msg
	}
	return s
}

// Is reports whether target is an *Error with the same Kafka error code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code
}
