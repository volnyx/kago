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

func tp(p int32) kt.TopicPartition { return kt.TopicPartition{Topic: "t", Partition: p} }

func batch(gen int32, p int32, from, n int) fetch.Batch {
	b := fetch.Batch{Gen: gen, Bytes: int64(n)}
	for i := 0; i < n; i++ {
		b.Records = append(b.Records, kt.Record{Topic: "t", Partition: p, Offset: int64(from + i)})
	}
	return b
}

func eventually(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func TestStrictOrderPerPartitionInParallel(t *testing.T) {
	var mu sync.Mutex
	seen := map[int32][]int64{}
	var concurrent, peak atomic.Int32
	h := func(ctx context.Context, r kt.Record) error {
		c := concurrent.Add(1)
		for {
			p := peak.Load()
			if c <= p || peak.CompareAndSwap(p, c) {
				break
			}
		}
		time.Sleep(100 * time.Microsecond)
		concurrent.Add(-1)
		mu.Lock()
		seen[r.Partition] = append(seen[r.Partition], r.Offset)
		mu.Unlock()
		return nil
	}
	p := NewPool(context.Background(), h, Options{})
	defer p.Close(context.Background())
	var qs []*fetch.Queue
	var specs []PartitionSpec
	for i := int32(0); i < 4; i++ {
		q := fetch.NewQueue()
		qs = append(qs, q)
		specs = append(specs, PartitionSpec{TP: tp(i), Queue: q, Gen: 1, Start: -1})
	}
	p.Assign(specs)
	for i, q := range qs {
		for b := 0; b < 5; b++ {
			q.Push(batch(1, int32(i), b*50, 50))
		}
	}
	eventually(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for i := int32(0); i < 4; i++ {
			if len(seen[i]) != 250 {
				return false
			}
		}
		return true
	})
	for part, offs := range seen {
		for i, o := range offs {
			if o != int64(i) {
				t.Fatalf("partition %d out of order at %d: %d", part, i, o)
			}
		}
	}
	if peak.Load() < 2 {
		t.Fatalf("partitions never ran in parallel (peak %d)", peak.Load())
	}
	if pts := p.CommitPoints(); pts[tp(0)] != 250 {
		t.Fatalf("commit point %v", pts)
	}
}

func TestWorkerCountFollowsAssignmentAndCap(t *testing.T) {
	p := NewPool(context.Background(), func(context.Context, kt.Record) error { return nil }, Options{MaxWorkers: 3})
	defer p.Close(context.Background())
	add := func(from, to int32) {
		var s []PartitionSpec
		for i := from; i < to; i++ {
			s = append(s, PartitionSpec{TP: tp(i), Queue: fetch.NewQueue(), Gen: 1, Start: -1})
		}
		p.Assign(s)
	}
	add(0, 2)
	if p.Workers() != 2 {
		t.Fatalf("2 partitions: %d workers", p.Workers())
	}
	add(2, 6)
	if p.Workers() != 3 {
		t.Fatalf("6 partitions, MaxWorkers 3: %d workers", p.Workers())
	}
	p.Revoke(context.Background(), []kt.TopicPartition{tp(0), tp(1), tp(2), tp(3), tp(4)})
	eventually(t, time.Second, func() bool { return p.Workers() == 1 })

	unlimited := NewPool(context.Background(), func(context.Context, kt.Record) error { return nil }, Options{MaxWorkers: 0})
	defer unlimited.Close(context.Background())
	var s []PartitionSpec
	for i := int32(0); i < 7; i++ {
		s = append(s, PartitionSpec{TP: tp(i), Queue: fetch.NewQueue(), Gen: 1, Start: -1})
	}
	unlimited.Assign(s)
	if unlimited.Workers() != 7 {
		t.Fatalf("MaxWorkers 0: %d workers for 7 partitions", unlimited.Workers())
	}
}

func TestFairnessWithFewerWorkersThanPartitions(t *testing.T) {
	var mu sync.Mutex
	var order []int32
	h := func(ctx context.Context, r kt.Record) error {
		mu.Lock()
		order = append(order, r.Partition)
		mu.Unlock()
		return nil
	}
	p := NewPool(context.Background(), h, Options{MaxWorkers: 1, Quantum: 10, QuantumTime: time.Hour})
	defer p.Close(context.Background())
	hot, c1, c2 := fetch.NewQueue(), fetch.NewQueue(), fetch.NewQueue()
	hot.Push(batch(1, 0, 0, 1000))
	c1.Push(batch(1, 1, 0, 3))
	c2.Push(batch(1, 2, 0, 3))
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: hot, Gen: 1, Start: -1}, {TP: tp(1), Queue: c1, Gen: 1, Start: -1}, {TP: tp(2), Queue: c2, Gen: 1, Start: -1}})
	eventually(t, 5*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(order) == 1006 })
	// cold partitions must finish within the first few turns, not after the hot one drains
	lastCold := 0
	for i, part := range order {
		if part != 0 {
			lastCold = i
		}
	}
	if lastCold > 40 {
		t.Fatalf("a cold partition waited until position %d of 1006", lastCold)
	}
}

func TestRevokeWaitsForInFlightAndCancelsContext(t *testing.T) {
	started := make(chan struct{})
	var sawCancel atomic.Bool
	h := func(ctx context.Context, r kt.Record) error {
		if r.Offset == 0 {
			close(started)
			<-ctx.Done()
			sawCancel.Store(true)
			time.Sleep(50 * time.Millisecond) // finish some work after the cancel
			return nil                        // completed: may be committed
		}
		return nil
	}
	p := NewPool(context.Background(), h, Options{})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, 5))
	<-started
	begin := time.Now()
	pts, err := p.Revoke(context.Background(), []kt.TopicPartition{tp(0)})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(begin) < 40*time.Millisecond {
		t.Fatal("revoke returned before the in-flight call")
	}
	if !sawCancel.Load() || pts[tp(0)] != 1 {
		t.Fatalf("commit point %v after revoke", pts)
	}
	if q.Len() != 0 {
		t.Fatal("revoked queue must be discarded")
	}
}

func TestRevokeTimeoutWithStuckHandler(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	started := make(chan struct{}, 1)
	p := NewPool(context.Background(), func(ctx context.Context, r kt.Record) error { started <- struct{}{}; <-block; return nil }, Options{})
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, 1))
	<-started
	if s := p.Stuck(0); len(s) != 1 {
		t.Fatalf("stuck %v", s)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := p.Revoke(ctx, []kt.TopicPartition{tp(0)}); !errors.Is(err, ErrRevokeTimeout) {
		t.Fatalf("want ErrRevokeTimeout, got %v", err)
	}
}

func TestPanicRecoveredAndErrorStopsPartition(t *testing.T) {
	var mu sync.Mutex
	errs := map[int32]error{}
	var processed atomic.Int32
	h := func(ctx context.Context, r kt.Record) error {
		processed.Add(1)
		switch {
		case r.Partition == 0 && r.Offset == 2:
			panic("boom")
		case r.Partition == 1 && r.Offset == 1:
			return errors.New("bad record")
		}
		return nil
	}
	p := NewPool(context.Background(), h, Options{OnError: func(tp kt.TopicPartition, off int64, err error) {
		mu.Lock()
		errs[tp.Partition] = err
		mu.Unlock()
	}})
	defer p.Close(context.Background())
	q0, q1 := fetch.NewQueue(), fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q0, Gen: 1, Start: 0}, {TP: tp(1), Queue: q1, Gen: 1, Start: 0}})
	q0.Push(batch(1, 0, 0, 5))
	q1.Push(batch(1, 1, 0, 5))
	eventually(t, 2*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(errs) == 2 })
	var pe *PanicError
	if !errors.As(errs[0], &pe) || len(pe.Stack) == 0 {
		t.Fatalf("panic not recovered as PanicError: %v", errs[0])
	}
	time.Sleep(20 * time.Millisecond)
	if n := processed.Load(); n != 5 { // 3 on p0 (0,1,2), 2 on p1 (0,1); nothing after a failure
		t.Fatalf("processed %d records, want 5", n)
	}
	pts := p.CommitPoints()
	if pts[tp(0)] != 2 || pts[tp(1)] != 1 {
		t.Fatalf("a failed record must not be committed: %v", pts)
	}
}

func TestStaleGenerationDropped(t *testing.T) {
	var got []int64
	var mu sync.Mutex
	b := fetch.NewBudget(1 << 20)
	b.Force(15)
	p := NewPool(context.Background(), func(ctx context.Context, r kt.Record) error {
		mu.Lock()
		got = append(got, r.Offset)
		mu.Unlock()
		return nil
	}, Options{Budget: b})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	q.Push(batch(1, 0, 0, 5))  // old generation
	q.Push(batch(2, 0, 5, 10)) // current
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 2, Start: 0}})
	eventually(t, time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 10 })
	if got[0] != 5 {
		t.Fatalf("stale batch delivered: %v", got)
	}
	if b.Used() != 0 {
		t.Fatalf("budget not released for dropped and delivered batches: %d", b.Used())
	}
}

func TestShutdownAbortIsNotAFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var failed atomic.Bool
	started := make(chan struct{})
	p := NewPool(ctx, func(ctx context.Context, r kt.Record) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}, Options{OnError: func(kt.TopicPartition, int64, error) { failed.Store(true) }})
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, 1))
	<-started
	cancel()
	if err := p.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if failed.Load() {
		t.Fatal("an abort from cancellation must not count as a handler failure")
	}
	if pts := p.CommitPoints(); pts[tp(0)] != 0 {
		t.Fatalf("aborted record committed: %v", pts)
	}
	p.Close(context.Background())
}
