// Package kago is a Kafka consumer-group client written against the Go
// standard library. It joins a group, receives partitions, fetches records and
// saves offsets, with at-least-once delivery by default.
//
//	c, err := kago.New(kago.Config{
//		Brokers: []string{"kafka:9092"},
//		GroupID: "billing",
//		Topics:  []string{"orders"},
//	}, kago.Typed(kago.JSON[Order](), func(ctx context.Context, m kago.Message[Order]) error {
//		return bill(ctx, m.Value)
//	}))
//	if err != nil {
//		log.Fatal(err)
//	}
//	if err := c.Run(ctx); err != nil {
//		log.Fatal(err) // handler error, fatal Kafka error, or ErrUnavailable
//	}
package kago

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/fetch"
	"github.com/volnyx/kago/internal/group"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/sasl"
	"github.com/volnyx/kago/internal/status"
	"github.com/volnyx/kago/internal/wire"
	"github.com/volnyx/kago/internal/work"
)

// Handler processes one record. Returning nil marks it done, so its offset can be saved.
type Handler interface {
	Handle(ctx context.Context, r Record) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, r Record) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, r Record) error { return f(ctx, r) }

// Middleware wraps a Handler (logging, metrics, tracing). Retries and
// dead-letter handling are Config.RetryAttempts, Backoff and OnHandlerError.
type Middleware func(Handler) Handler

// Record is one consumed record. Key and Value alias the fetch buffer: they
// stay valid as long as you hold them, and holding one keeps its whole fetch
// response alive.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte // aliases the fetch buffer
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// Header is one record header.
type Header = kt.Header

// TopicPartition names one partition of one topic.
type TopicPartition = kt.TopicPartition

// Decoder turns a record value into T. Any type with this method works;
// nothing needs registering.
type Decoder[T any] interface {
	Decode([]byte) (T, error)
}

// DecodeFunc is a plain func used as a Decoder.
type DecodeFunc[T any] func([]byte) (T, error)

// Decode calls f.
func (f DecodeFunc[T]) Decode(b []byte) (T, error) { return f(b) }

// Message is a record with a decoded value.
type Message[T any] struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     T
	Headers   []Header
	Timestamp time.Time
}

// DecodeError reports a value the Decoder rejected.
type DecodeError struct {
	Topic     string
	Partition int32
	Offset    int64
	Err       error
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("kago: decode %s-%d at offset %d: %v", e.Topic, e.Partition, e.Offset, e.Err)
}
func (e *DecodeError) Unwrap() error { return e.Err }

// Typed adapts a typed handler: d decodes each value, fn receives the result.
// A decode failure is returned as a *DecodeError, which by default stops Run.
func Typed[T any](d Decoder[T], fn func(context.Context, Message[T]) error) Handler {
	return HandlerFunc(func(ctx context.Context, r Record) error {
		v, err := d.Decode(r.Value)
		if err != nil {
			return &DecodeError{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Err: err}
		}
		return fn(ctx, Message[T]{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Key: r.Key, Value: v, Headers: r.Headers, Timestamp: r.Timestamp})
	})
}

// JSON returns a Decoder backed by the standard library's encoding/json. It is
// a convenience; hot paths should pass a faster Decoder.
func JSON[T any]() Decoder[T] {
	return DecodeFunc[T](func(b []byte) (T, error) {
		var v T
		err := json.Unmarshal(b, &v)
		return v, err
	})
}

type loggerKey struct{}

func loggerFrom(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok && l != nil {
		return l
	}
	return slog.Default()
}

// Drop logs a record whose handler kept failing and skips it. Use it as
// Config.OnHandlerError; it logs through Config.Logger.
func Drop(ctx context.Context, r Record, err error) error {
	loggerFrom(ctx).Warn("kago: dropping record after its handler kept failing",
		"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", err)
	return nil
}

// SASL authenticates each connection. PLAIN and SCRAM are built in; other
// mechanisms (OAUTHBEARER, GSSAPI, cloud IAM) implement this interface.
type SASL = kt.SASL

// SASLSession is one authentication exchange on one connection.
type SASLSession = kt.SASLSession

// Plain returns SASL/PLAIN. It sends the password in clear text: use it only
// with TLS.
func Plain(user, pass string) SASL { return sasl.Plain{User: user, Pass: pass} }

// ScramSHA256 returns SASL/SCRAM-SHA-256.
func ScramSHA256(user, pass string) SASL { return sasl.ScramSHA256(user, pass) }

// ScramSHA512 returns SASL/SCRAM-SHA-512.
func ScramSHA512(user, pass string) SASL { return sasl.ScramSHA512(user, pass) }

// StartOffset is where a partition with no saved offset starts.
type StartOffset int

const (
	Earliest StartOffset = iota // the oldest retained record (default)
	Latest                      // only records produced from now on
)

// Generation identifies one membership generation of one member.
type Generation = kt.Generation

// OffsetStore loads and saves consumed offsets. The broker store is the
// default; implement this to keep offsets elsewhere (e.g. in the same database
// transaction as your results).
type OffsetStore = kt.OffsetStore

// Health is a snapshot for probes and metrics.
type Health = kt.Health

// State is the consumer's overall health.
type State = kt.State

const (
	Healthy     = kt.Healthy
	Degraded    = kt.Degraded
	Unavailable = kt.Unavailable
)

// Event reports one change in the consumer's state.
type Event = kt.Event

// EventKind says what changed.
type EventKind = kt.EventKind

const (
	BrokerDown       = kt.BrokerDown
	BrokerUp         = kt.BrokerUp
	CoordinatorLost  = kt.CoordinatorLost
	CoordinatorFound = kt.CoordinatorFound
	PartitionsParked = kt.PartitionsParked
	Rebalanced       = kt.Rebalanced
	OffsetReset      = kt.OffsetReset
	HandlerTimeout   = kt.HandlerTimeout
	EventsDropped    = kt.EventsDropped
)

// Error is a fatal Kafka error, carrying the Kafka error code. Use errors.Is
// with the sentinels below.
type Error = kt.Error

// HandlerError is returned by Run when a handler fails; it unwraps to the
// handler's error.
type HandlerError = group.HandlerError

// Sentinels for errors.Is against *Error.
var (
	ErrTopicAuthorization = &Error{Code: int16(wire.TopicAuthorizationFailed), Name: wire.TopicAuthorizationFailed.String()}
	ErrGroupAuthorization = &Error{Code: int16(wire.GroupAuthorizationFailed), Name: wire.GroupAuthorizationFailed.String()}
	ErrInvalidGroupID     = &Error{Code: int16(wire.InvalidGroupID), Name: wire.InvalidGroupID.String()}
	ErrUnsupportedVersion = &Error{Code: int16(wire.UnsupportedVersion), Name: wire.UnsupportedVersion.String()}
	ErrCorruptMessage     = &Error{Code: int16(wire.CorruptMessage), Name: wire.CorruptMessage.String()}
	ErrSASLAuthentication = &Error{Code: int16(wire.SaslAuthenticationFailed), Name: wire.SaslAuthenticationFailed.String()}
	ErrSASLMechanism      = &Error{Code: int16(wire.UnsupportedSaslMechanism), Name: wire.UnsupportedSaslMechanism.String()}
)

// ErrUnsupportedCodec is wrapped by Run's error when a batch uses a
// compression codec this build cannot decode.
var ErrUnsupportedCodec = wire.ErrUnsupportedCodec

// ErrUnavailable is returned by Run once nothing could be fetched for MaxUnavailable.
var ErrUnavailable = kt.ErrUnavailable

// Codec decompresses one RecordBatch records section. gzip, Snappy, LZ4 and
// Zstd are built in; RegisterCodec replaces any of them.
type Codec = wire.Codec

// Kafka compression codec IDs, for RegisterCodec.
const (
	CodecGzip   int8 = wire.CompressionGzip
	CodecSnappy int8 = wire.CompressionSnappy
	CodecLZ4    int8 = wire.CompressionLZ4
	CodecZstd   int8 = wire.CompressionZstd
)

// RegisterCodec replaces the decompressor for a Kafka compression codec ID.
func RegisterCodec(id int8, c Codec) { wire.RegisterCodec(id, c) }

// Config configures a Consumer. Only Brokers, GroupID and Topics are
// required; zero values mean the defaults shown. Every boolean is phrased so
// that false is the safe choice.
type Config struct {
	// Required.
	Brokers []string // bootstrap "host:port"; prefer a stable DNS name
	GroupID string
	Topics  []string

	// Optional: zero values mean the defaults shown.
	ClientID         string        // "kago"
	TLS              *tls.Config   // nil = plaintext
	SASL             SASL          // nil = no authentication
	MaxWorkers       int           // 0 = one per assigned partition
	StartOffset      StartOffset   // Earliest (default) | Latest
	CommitInterval   time.Duration // 5s
	SkipRevokeCommit bool          // false = save offsets on revoke and shutdown
	Offsets          OffsetStore   // nil = broker store
	MaxUnavailable   time.Duration // 2m; then Run returns ErrUnavailable

	RetryAttempts  int                                                  // retries after a failed Handle; values below 1 mean 1
	Backoff        func(retry int) time.Duration                        // wait before retry n (from 1); nil = retry immediately
	OnHandlerError func(ctx context.Context, r Record, err error) error // after the last retry; nil = stop Run; return nil to drop

	SessionTimeout    time.Duration // 45s
	HeartbeatInterval time.Duration // 3s
	RebalanceTimeout  time.Duration // 5m; also the max duration of one Handle call

	FetchMinBytes           int32         // 1
	FetchMaxWait            time.Duration // 500ms
	FetchMaxBytes           int32         // 50 MiB
	PartitionMaxBytes       int32         // 1 MiB
	MaxBufferedBytes        int64         // 64 MiB for the whole consumer
	MaxBufferedPerPartition int64         // 4 MiB

	Dial   func(ctx context.Context, network, addr string) (net.Conn, error) // tests, custom networking
	Logger *slog.Logger

	OnAssigned func(ctx context.Context, tps []TopicPartition)
	OnRevoked  func(ctx context.Context, tps []TopicPartition)
}

// tuning holds internal knobs that tests shorten. Zero values mean defaults.
type tuning struct {
	backoffMin, backoffMax time.Duration
	livenessCheck          time.Duration
	shutdownTimeout        time.Duration
	requestTimeout         time.Duration
	metadataMaxAge         time.Duration
	quantum                int
	quantumTime            time.Duration
}

// Consumer is one group member. Create it with New and call Run once.
type Consumer struct {
	cfg     Config
	handler Handler
	tracker *status.Tracker
	started atomic.Bool
	tune    tuning
}

func (c *Config) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	if c.ClientID == "" {
		c.ClientID = "kago"
	}
	set(&c.CommitInterval, 5*time.Second)
	set(&c.MaxUnavailable, 2*time.Minute)
	set(&c.SessionTimeout, 45*time.Second)
	set(&c.HeartbeatInterval, 3*time.Second)
	set(&c.RebalanceTimeout, 5*time.Minute)
	set(&c.FetchMaxWait, 500*time.Millisecond)
	if c.FetchMinBytes == 0 {
		c.FetchMinBytes = 1
	}
	if c.FetchMaxBytes == 0 {
		c.FetchMaxBytes = 50 << 20
	}
	if c.PartitionMaxBytes == 0 {
		c.PartitionMaxBytes = 1 << 20
	}
	if c.MaxBufferedBytes == 0 {
		c.MaxBufferedBytes = 64 << 20
	}
	if c.MaxBufferedPerPartition == 0 {
		c.MaxBufferedPerPartition = 4 << 20
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

func (c *Config) validate() error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf("kago: config: "+format, a...)) }
	if len(c.Brokers) == 0 {
		bad("Brokers is required")
	}
	if c.GroupID == "" {
		bad("GroupID is required")
	}
	if len(c.Topics) == 0 {
		bad("Topics is required")
	}
	for _, t := range c.Topics {
		if t == "" {
			bad("empty topic name")
		}
	}
	for name, d := range map[string]time.Duration{"CommitInterval": c.CommitInterval, "MaxUnavailable": c.MaxUnavailable,
		"SessionTimeout": c.SessionTimeout, "HeartbeatInterval": c.HeartbeatInterval, "RebalanceTimeout": c.RebalanceTimeout, "FetchMaxWait": c.FetchMaxWait} {
		if d < 0 {
			bad("%s must not be negative", name)
		}
	}
	if c.HeartbeatInterval >= c.SessionTimeout {
		bad("HeartbeatInterval (%v) must be below SessionTimeout (%v)", c.HeartbeatInterval, c.SessionTimeout)
	}
	if c.MaxWorkers < 0 {
		bad("MaxWorkers must not be negative")
	}
	if c.StartOffset != Earliest && c.StartOffset != Latest {
		bad("unknown StartOffset %d", c.StartOffset)
	}
	if c.FetchMinBytes < 0 || c.FetchMaxBytes < 0 || c.PartitionMaxBytes < 0 || c.MaxBufferedBytes < 0 || c.MaxBufferedPerPartition < 0 {
		bad("byte limits must not be negative")
	}
	if c.FetchMinBytes > c.FetchMaxBytes {
		bad("FetchMinBytes (%d) exceeds FetchMaxBytes (%d)", c.FetchMinBytes, c.FetchMaxBytes)
	}
	return errors.Join(errs...)
}

// New validates cfg, applies defaults and returns a Consumer. Middleware wraps
// h in order: mw[0] is the outermost.
func New(cfg Config, h Handler, mw ...Middleware) (*Consumer, error) {
	if h == nil {
		return nil, errors.New("kago: nil Handler")
	}
	cfg.Topics = append([]string(nil), cfg.Topics...)
	cfg.Brokers = append([]string(nil), cfg.Brokers...)
	cfg.defaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	for i := len(mw) - 1; i >= 0; i-- {
		h = mw[i](h)
	}
	return &Consumer{cfg: cfg, handler: h, tracker: status.New(status.DefaultBuffer, nil)}, nil
}

// Health returns a snapshot for readiness probes and metrics.
func (c *Consumer) Health() Health { return c.tracker.Health() }

// Events returns a buffered, lossy event stream. kago never blocks on it;
// dropped events are counted and reported with an EventsDropped event.
func (c *Consumer) Events() <-chan Event { return c.tracker.Events() }

// Run joins the group and processes records until ctx is cancelled (it then
// drains in-flight handlers, saves offsets, leaves the group and returns nil)
// or a terminal error occurs: a handler's error once its retries ran out and
// OnHandlerError did not drop it (a *HandlerError), a fatal Kafka error
// (*Error, including authentication and authorization), or ErrUnavailable. Transient errors never reach Run;
// they show in Health and Events. Run may be called once.
func (c *Consumer) Run(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return errors.New("kago: Run called more than once")
	}
	cfg := c.cfg
	reset := wire.TimestampEarliest
	if cfg.StartOffset == Latest {
		reset = wire.TimestampLatest
	}
	copts := conn.Options{ClientID: cfg.ClientID, RequestTimeout: c.tune.requestTimeout, TLS: cfg.TLS, SASL: cfg.SASL}
	if cfg.Dial != nil {
		copts.Dial = cfg.Dial
	}
	var onErr func(ctx context.Context, r kt.Record, err error) error
	if cfg.OnHandlerError != nil {
		hook, logger := cfg.OnHandlerError, cfg.Logger
		onErr = func(ctx context.Context, r kt.Record, err error) error {
			return hook(context.WithValue(ctx, loggerKey{}, logger), Record(r), err)
		}
	}
	cl := cluster.New(cluster.Options{
		Seeds: cfg.Brokers, Topics: cfg.Topics, Conn: copts, MaxAge: c.tune.metadataMaxAge,
		BackoffMin: c.tune.backoffMin, BackoffMax: c.tune.backoffMax, Logger: cfg.Logger,
	})
	h := c.handler
	m := group.New(cl, c.tracker, func(ctx context.Context, r kt.Record) error { return h.Handle(ctx, Record(r)) }, group.Options{
		GroupID: cfg.GroupID, Topics: cfg.Topics,
		SessionTimeout: cfg.SessionTimeout, RebalanceTimeout: cfg.RebalanceTimeout, HeartbeatInterval: cfg.HeartbeatInterval,
		CommitInterval: cfg.CommitInterval, MaxUnavailable: cfg.MaxUnavailable, ResetTimestamp: reset, SkipRevokeCommit: cfg.SkipRevokeCommit,
		Store: cfg.Offsets, OnAssigned: cfg.OnAssigned, OnRevoked: cfg.OnRevoked,
		Conn: copts,
		Fetch: fetch.Options{
			MaxWait: cfg.FetchMaxWait, MinBytes: cfg.FetchMinBytes, MaxBytes: cfg.FetchMaxBytes, PartitionMaxBytes: cfg.PartitionMaxBytes,
			PerPartitionCap: cfg.MaxBufferedPerPartition, ResetTimestamp: reset, Budget: fetch.NewBudget(cfg.MaxBufferedBytes), Logger: cfg.Logger,
		},
		Work: work.Options{MaxWorkers: cfg.MaxWorkers, Quantum: c.tune.quantum, QuantumTime: c.tune.quantumTime,
			RetryAttempts: cfg.RetryAttempts, Backoff: cfg.Backoff, OnHandlerError: onErr, Logger: cfg.Logger},
		BackoffMin: c.tune.backoffMin, BackoffMax: c.tune.backoffMax,
		LivenessCheck: c.tune.livenessCheck, ShutdownTimeout: c.tune.shutdownTimeout, Logger: cfg.Logger,
	})
	return m.Run(ctx)
}
