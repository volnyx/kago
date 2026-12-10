package kago

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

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
