package kago

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// R3 phase 1: an in-flight handler finishes with its context intact after Run
// is cancelled, and its offset is saved.
func TestShutdownLetsInFlightHandlerFinish(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	produce(f, "t", 1, 1)
	started := make(chan struct{})
	var sawCancel atomic.Bool
	h := HandlerFunc(func(ctx context.Context, r Record) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		sawCancel.Store(ctx.Err() != nil)
		return nil
	})
	cfg := fastConfig(f, "g", "t")
	cfg.ShutdownTimeout = 3 * time.Second
	r := start(t, cfg, h)
	<-started
	begin := time.Now()
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if sawCancel.Load() {
		t.Fatal("handler context was cancelled during the grace period")
	}
	if got := f.Committed("g", "t", 0); got != 1 {
		t.Fatalf("committed %d after a graceful drain, want 1", got)
	}
	if d := time.Since(begin); d > 3*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
}

// R3 phase 2: a handler still running at the grace deadline gets its context
// cancelled, the unfinished record is not committed, and Run returns within
// ShutdownTimeout.
func TestShutdownCancelsSlowHandlerAtDeadline(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	produce(f, "t", 1, 1)
	started := make(chan struct{})
	h := HandlerFunc(func(ctx context.Context, r Record) error {
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Second):
			return nil
		}
	})
	cfg := fastConfig(f, "g", "t")
	cfg.ShutdownTimeout = time.Second
	r := start(t, cfg, h)
	<-started
	begin := time.Now()
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(begin); d > cfg.ShutdownTimeout+500*time.Millisecond {
		t.Fatalf("Run returned after %v, ShutdownTimeout is %v", d, cfg.ShutdownTimeout)
	}
	if got := f.Committed("g", "t", 0); got > 0 {
		t.Fatalf("an unfinished record was committed (%d)", got)
	}
}

// R3: even a handler that ignores its context cannot hold Run past
// ShutdownTimeout.
func TestShutdownBoundedWithStuckHandler(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	produce(f, "t", 1, 1)
	started := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h := HandlerFunc(func(ctx context.Context, r Record) error {
		close(started)
		<-release // ignores ctx
		return nil
	})
	cfg := fastConfig(f, "g", "t")
	cfg.ShutdownTimeout = time.Second
	c, err := New(cfg, h)
	if err != nil {
		t.Fatal(err)
	}
	c.tune = fastTune()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	<-started
	begin := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if d := time.Since(begin); d > cfg.ShutdownTimeout+500*time.Millisecond {
		t.Fatalf("Run returned after %v with a stuck handler", d)
	}
}
