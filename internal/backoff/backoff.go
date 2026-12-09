// Package backoff is the one retry delay policy kago uses everywhere:
// exponential with full jitter, 100 ms up to 10 s by default.
package backoff

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// Defaults from the design: 100 ms up to 10 s.
const (
	DefaultMin = 100 * time.Millisecond
	DefaultMax = 10 * time.Second
)

// Backoff produces growing, jittered delays. Safe for concurrent use.
type Backoff struct {
	Min, Max time.Duration

	mu      sync.Mutex
	attempt int
}

// New returns a Backoff with the given bounds (zero values mean the defaults).
func New(min, max time.Duration) *Backoff {
	if min <= 0 {
		min = DefaultMin
	}
	if max < min {
		max = DefaultMax
		if max < min {
			max = min
		}
	}
	return &Backoff{Min: min, Max: max}
}

// Next returns the next delay: uniform in [Min/2, cap], where cap = min(Max, Min*2^attempt).
// The floor keeps a retry loop from spinning on a zero delay.
func (b *Backoff) Next() time.Duration {
	b.mu.Lock()
	n := b.attempt
	if b.attempt < 32 {
		b.attempt++
	}
	b.mu.Unlock()
	cap := b.Min
	for i := 0; i < n && cap < b.Max; i++ {
		cap *= 2
	}
	if cap > b.Max {
		cap = b.Max
	}
	floor := b.Min / 2
	if cap <= floor {
		return cap
	}
	return floor + time.Duration(rand.Int64N(int64(cap-floor)+1))
}

// Reset returns the delay to Min, e.g. after a successful connect.
func (b *Backoff) Reset() {
	b.mu.Lock()
	b.attempt = 0
	b.mu.Unlock()
}

// Attempt reports how many delays have been handed out since the last Reset.
func (b *Backoff) Attempt() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.attempt
}

// Sleep waits d or until ctx is done.
func Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
