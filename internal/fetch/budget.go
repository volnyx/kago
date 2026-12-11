// Package fetch runs one fetch goroutine per read broker. Fetchers fill
// per-partition queues under a consumer-wide byte budget.
package fetch

import (
	"container/list"
	"context"
	"sync"

	"github.com/volnyx/kago/internal/kt"
)

// Budget is a FIFO byte-weighted semaphore: waiters are served in arrival
// order, so no fetcher starves.
type Budget struct {
	mu      sync.Mutex
	cap     int64
	used    int64
	waiters list.List // of *waiter
}

type waiter struct {
	n     int64
	ready chan struct{}
}

// NewBudget returns a budget of cap bytes.
func NewBudget(cap int64) *Budget { return &Budget{cap: cap} }

// Cap returns the budget size.
func (b *Budget) Cap() int64 { return b.cap }

// Used returns the bytes currently held.
func (b *Budget) Used() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// Acquire reserves n bytes (capped at the budget size), waiting in FIFO order.
// It returns the bytes actually reserved.
func (b *Budget) Acquire(ctx context.Context, n int64) (int64, error) {
	if n > b.cap {
		n = b.cap
	}
	if n <= 0 {
		return 0, nil
	}
	b.mu.Lock()
	if b.waiters.Len() == 0 && b.used+n <= b.cap {
		b.used += n
		b.mu.Unlock()
		return n, nil
	}
	w := &waiter{n: n, ready: make(chan struct{})}
	e := b.waiters.PushBack(w)
	b.mu.Unlock()
	select {
	case <-w.ready:
		return n, nil
	case <-ctx.Done():
		b.mu.Lock()
		select {
		case <-w.ready: // granted while we were cancelling: give it back
			b.used -= n
		default:
			b.waiters.Remove(e)
		}
		b.notifyLocked()
		b.mu.Unlock()
		return 0, ctx.Err()
	}
}

// TryAcquire takes up to n free bytes without waiting and returns how many it
// took: none while other callers are waiting, so it never overtakes them.
func (b *Budget) TryAcquire(n int64) int64 {
	if n <= 0 {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.waiters.Len() > 0 {
		return 0
	}
	got := min(n, b.cap-b.used)
	if got <= 0 {
		return 0
	}
	b.used += got
	return got
}

// Release returns n bytes.
func (b *Budget) Release(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
	b.notifyLocked()
	b.mu.Unlock()
}

// Force takes n more bytes without waiting. A broker may return more than
// requested (the first batch always fits), and the bytes must still be counted.
func (b *Budget) Force(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.used += n
	b.mu.Unlock()
}

func (b *Budget) notifyLocked() {
	for {
		f := b.waiters.Front()
		if f == nil {
			return
		}
		w := f.Value.(*waiter)
		if b.used+w.n > b.cap {
			return
		}
		b.used += w.n
		b.waiters.Remove(f)
		close(w.ready)
	}
}

// Batch is a run of decoded records for one partition, tagged with the
// assignment generation it was fetched under.
type Batch struct {
	Gen     int32
	Records []kt.Record
	Epochs  []int32 // leader epoch of each record's batch (may be nil)
	Bytes   int64
}

// Queue is one partition's buffer between its fetcher and its worker.
type Queue struct {
	mu      sync.Mutex
	batches []Batch
	bytes   int64
	notify  func() // called after Push (the worker scheduler)
	onPop   func() // called after Pop/Drain (wakes the fetcher)
}

// NewQueue returns an empty queue.
func NewQueue() *Queue { return &Queue{} }

// SetNotify installs the push callback.
func (q *Queue) SetNotify(f func()) { q.mu.Lock(); q.notify = f; q.mu.Unlock() }

// SetOnPop installs the pop callback.
func (q *Queue) SetOnPop(f func()) { q.mu.Lock(); q.onPop = f; q.mu.Unlock() }

// Push appends a batch.
func (q *Queue) Push(b Batch) {
	q.mu.Lock()
	q.batches = append(q.batches, b)
	q.bytes += b.Bytes
	f := q.notify
	q.mu.Unlock()
	if f != nil {
		f()
	}
}

// Pop removes the oldest batch.
func (q *Queue) Pop() (Batch, bool) {
	q.mu.Lock()
	if len(q.batches) == 0 {
		q.mu.Unlock()
		return Batch{}, false
	}
	b := q.batches[0]
	q.batches[0] = Batch{}
	q.batches = q.batches[1:]
	q.bytes -= b.Bytes
	f := q.onPop
	q.mu.Unlock()
	if f != nil {
		f()
	}
	return b, true
}

// Len returns the number of queued batches.
func (q *Queue) Len() int { q.mu.Lock(); defer q.mu.Unlock(); return len(q.batches) }

// Bytes returns the bytes queued and not yet handed to a worker.
func (q *Queue) Bytes() int64 { q.mu.Lock(); defer q.mu.Unlock(); return q.bytes }

// Drain discards every batch and returns their bytes.
func (q *Queue) Drain() int64 {
	q.mu.Lock()
	n := q.bytes
	q.batches = nil
	q.bytes = 0
	f := q.onPop
	q.mu.Unlock()
	if f != nil {
		f()
	}
	return n
}
