package kago

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/wire"
)

// P1: New reports every configuration problem at once, each with what to fix.
func TestConfigReportsAllProblemsAtOnce(t *testing.T) {
	h := HandlerFunc(func(context.Context, Record) error { return nil })
	_, err := New(Config{
		Brokers: []string{"kafka"}, GroupID: "g",
		HeartbeatInterval: time.Minute, SessionTimeout: 10 * time.Second, RebalanceTimeout: 5 * time.Second,
		MaxBufferedBytes: 1 << 20, MaxBufferedPerPartition: 2 << 20, MaxBatchBytes: 4 << 20,
		RetryAttempts: -1, ShutdownTimeout: -time.Second, Delivery: 9, CommitMode: 9,
	}, h)
	if err == nil {
		t.Fatal("want errors")
	}
	for _, want := range []string{`broker "kafka" is not host:port`, "Topic is required", "RebalanceTimeout", "HeartbeatInterval", "MaxBufferedPerPartition", "MaxBatchBytes", "RetryAttempts", "ShutdownTimeout", "Delivery", "CommitMode"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q:\n%v", want, err)
		}
	}
}

// P1: a smaller MaxBufferedBytes clamps the per-partition default instead of
// failing validation.
func TestSmallBufferClampsPerPartitionDefault(t *testing.T) {
	h := HandlerFunc(func(context.Context, Record) error { return nil })
	c, err := New(Config{Brokers: []string{"k:9092"}, GroupID: "g", Topic: "t", MaxBufferedBytes: 1 << 20}, h)
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.MaxBufferedPerPartition != 1<<20 || c.cfg.MaxBatchBytes != 1<<20 {
		t.Fatalf("per-partition default %d, batch default %d, want both clamped to 1 MiB", c.cfg.MaxBufferedPerPartition, c.cfg.MaxBatchBytes)
	}
}

// P1: Run may be called once.
func TestRunTwiceFails(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	r := start(t, fastConfig(f, "g", "t"), newCollector())
	eventually(t, 10*time.Second, "first Run joined", func() bool { return f.Stable("g", 1) })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.c.Run(ctx); err == nil || !strings.Contains(err.Error(), "more than once") {
		t.Fatalf("second Run: %v", err)
	}
}

// P1: a session timeout the broker rejects is fatal with the bounds named.
func TestInvalidSessionTimeoutHint(t *testing.T) {
	err := wire.Fatal(wire.InvalidSessionTimeout, "JoinGroup", "g")
	if !errors.Is(err, &Error{Code: int16(wire.InvalidSessionTimeout)}) || !strings.Contains(err.Error(), "group.min.session.timeout.ms") {
		t.Fatalf("hint missing: %v", err)
	}
}

func TestTypedJSONAndDecodeError(t *testing.T) {
	type order struct {
		ID int `json:"id"`
	}
	f := newFake(t, 1, map[string]int32{"orders": 1})
	f.Produce("orders", 0, kfake.Rec{Value: []byte(`{"id":7}`)})
	f.Produce("orders", 0, kfake.Rec{Value: []byte(`not json`)})
	var got atomic.Int32
	r := start(t, fastConfig(f, "g", "orders"), Typed(JSON[order](), func(ctx context.Context, m Message[order]) error {
		got.Store(int32(m.Value.ID))
		return nil
	}))
	err := r.wait(t, 10*time.Second)
	var de *DecodeError
	if !errors.As(err, &de) || de.Offset != 1 || got.Load() != 7 {
		t.Fatalf("decoded %d, err %v", got.Load(), err)
	}
}

func TestConfigValidationAndDefaults(t *testing.T) {
	h := HandlerFunc(func(context.Context, Record) error { return nil })
	if _, err := New(Config{}, h); err == nil {
		t.Fatal("empty config must fail")
	}
	if _, err := New(Config{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t"}, nil); err == nil {
		t.Fatal("nil handler must fail")
	}
	bad := []Config{
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: ""},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", HeartbeatInterval: time.Minute, SessionTimeout: time.Second},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", MaxWorkers: -1},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", FetchMinBytes: 100, FetchMaxBytes: 10},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", StartOffset: 7},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", CommitInterval: -time.Second},
	}
	for i, cfg := range bad {
		if _, err := New(cfg, h); err == nil {
			t.Fatalf("case %d must fail validation", i)
		}
	}
	c, err := New(Config{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t"}, h)
	if err != nil {
		t.Fatal(err)
	}
	d := c.cfg
	if d.ClientID != "kago" || d.CommitInterval != 5*time.Second || d.MaxUnavailable != 2*time.Minute || d.SessionTimeout != 45*time.Second ||
		d.HeartbeatInterval != 3*time.Second || d.RebalanceTimeout != 5*time.Minute || d.FetchMinBytes != 1 || d.FetchMaxWait != 500*time.Millisecond ||
		d.FetchMaxBytes != 50<<20 || d.PartitionMaxBytes != 1<<20 || d.MaxBufferedBytes != 64<<20 || d.MaxBufferedPerPartition != 4<<20 ||
		d.MaxWorkers != 0 || d.StartOffset != Earliest || d.SkipRevokeCommit || d.Offsets != nil {
		t.Fatalf("defaults %+v", d)
	}
	if c.Health().State != Unavailable {
		t.Fatal("before Run nothing is reachable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.Run(ctx)
	if err := c.Run(context.Background()); err == nil {
		t.Fatal("Run may be called once")
	}
}

func TestMiddlewareOrder(t *testing.T) {
	var order []string
	mw := func(name string) Middleware {
		return func(next Handler) Handler {
			return HandlerFunc(func(ctx context.Context, r Record) error {
				order = append(order, name)
				return next.Handle(ctx, r)
			})
		}
	}
	c, err := New(Config{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t"},
		HandlerFunc(func(context.Context, Record) error { order = append(order, "h"); return nil }), mw("outer"), mw("inner"))
	if err != nil {
		t.Fatal(err)
	}
	c.handler.Handle(context.Background(), Record{})
	if fmt.Sprint(order) != "[outer inner h]" {
		t.Fatalf("order %v", order)
	}
}

func TestDecodeFuncIsADecoder(t *testing.T) {
	var d Decoder[int] = DecodeFunc[int](func(b []byte) (int, error) { return len(b), nil })
	h := Typed(d, func(ctx context.Context, m Message[int]) error {
		if m.Value != 3 || m.Offset != 9 {
			return fmt.Errorf("got %+v", m)
		}
		return nil
	})
	if err := h.Handle(context.Background(), Record{Offset: 9, Value: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
}
