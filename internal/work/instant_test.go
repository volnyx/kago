package work

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/fetch"
	"github.com/volnyx/kago/internal/kt"
)

// An Instant save that fails is retried on the partition's own worker, and
// the next batch waits for it (at-least-once).
func TestInstantSaveRetriesBeforeNextBatch(t *testing.T) {
	var mu sync.Mutex
	var saves []int64
	var fails atomic.Int32
	fails.Store(2)
	var handled atomic.Int64
	p := NewPool(context.Background(), func(context.Context, kt.Record) error { handled.Add(1); return nil }, Options{
		BackoffMin: time.Millisecond, BackoffMax: 2 * time.Millisecond,
		Instant: func(_ context.Context, _ kt.TopicPartition, next int64, _ int32) error {
			if fails.Add(-1) >= 0 {
				return errors.New("coordinator away")
			}
			mu.Lock()
			saves = append(saves, next)
			mu.Unlock()
			return nil
		},
	})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	q.Push(batch(1, 0, 0, 3))
	q.Push(batch(1, 0, 3, 2))
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	eventually(t, time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(saves) == 2 })
	mu.Lock()
	defer mu.Unlock()
	if saves[0] != 3 || saves[1] != 5 || handled.Load() != 5 {
		t.Fatalf("saves %v handled %d; want one save per batch end, after retries", saves, handled.Load())
	}
}

// A fatal Instant save error stops the partition through OnError.
func TestInstantSaveFatalStopsPartition(t *testing.T) {
	fatal := errors.New("authorization")
	got := make(chan error, 1)
	p := NewPool(context.Background(), func(context.Context, kt.Record) error { return nil }, Options{
		AtMostOnce: true,
		Instant:    func(context.Context, kt.TopicPartition, int64, int32) error { return fatal },
		IsFatal:    func(err error) bool { return errors.Is(err, fatal) },
		OnError:    func(_ kt.TopicPartition, _ int64, err error) { got <- err },
	})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	q.Push(batch(1, 0, 0, 3))
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	select {
	case err := <-got:
		if !errors.Is(err, fatal) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("fatal save not reported")
	}
}

// A retrying Instant save ends when the partition is revoked.
func TestInstantSaveEndsOnRevoke(t *testing.T) {
	p := NewPool(context.Background(), func(context.Context, kt.Record) error { return nil }, Options{
		BackoffMin: time.Millisecond, BackoffMax: 2 * time.Millisecond,
		Instant: func(context.Context, kt.TopicPartition, int64, int32) error { return errors.New("down") },
	})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	q.Push(batch(1, 0, 0, 1))
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	time.Sleep(20 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	points, err := p.Revoke(ctx, []kt.TopicPartition{tp(0)})
	if err != nil || points[tp(0)] != 1 {
		t.Fatalf("revoke: %v %v", points, err)
	}
}
