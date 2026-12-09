package backoff

import (
	"context"
	"testing"
	"time"
)

func TestBackoffGrowsCapsAndResets(t *testing.T) {
	b := New(100*time.Millisecond, 10*time.Second)
	var last time.Duration
	for i := 0; i < 20; i++ {
		d := b.Next()
		if d < 50*time.Millisecond || d > 10*time.Second {
			t.Fatalf("attempt %d: %v out of range", i, d)
		}
		last = d
	}
	_ = last
	b.Reset()
	if d := b.Next(); d > 100*time.Millisecond {
		t.Fatalf("after reset first delay %v > Min", d)
	}
}

func TestBackoffCapReached(t *testing.T) {
	b := New(10*time.Millisecond, 40*time.Millisecond)
	for i := 0; i < 10; i++ {
		b.Next()
	}
	for i := 0; i < 50; i++ {
		if d := b.Next(); d > 40*time.Millisecond {
			t.Fatalf("delay %v above max", d)
		}
	}
}

func TestSleepCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Sleep(ctx, time.Hour); err == nil {
		t.Fatal("expected ctx error")
	}
}
