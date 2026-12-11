package work

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/fetch"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/obs"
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
	// 3 on p0 (0,1,2) and 2 on p1 (0,1), plus the default single retry of each
	// failing record; nothing after a failure.
	if n := processed.Load(); n != 7 {
		t.Fatalf("processed %d calls, want 7", n)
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

// countHandler counts log records per level.
type countHandler struct {
	mu     sync.Mutex
	levels map[slog.Level]int
}

func (h *countHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.levels == nil {
		h.levels = map[slog.Level]int{}
	}
	h.levels[r.Level]++
	return nil
}
func (h *countHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countHandler) WithGroup(string) slog.Handler      { return h }
func (h *countHandler) count(l slog.Level) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.levels[l]
}

// runOne feeds records 0..n-1 of one partition through a pool and waits until
// the partition fails or every record is done.
func runOne(t *testing.T, n int64, h Handler, opts Options) (calls map[int64]int, failed error, commit int64) {
	t.Helper()
	var mu sync.Mutex
	calls = map[int64]int{}
	done := make(chan error, 1)
	opts.OnError = func(_ kt.TopicPartition, _ int64, err error) { done <- err }
	p := NewPool(context.Background(), func(ctx context.Context, r kt.Record) error {
		mu.Lock()
		calls[r.Offset]++
		mu.Unlock()
		return h(ctx, r)
	}, opts)
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, int(n)))
	deadline := time.After(3 * time.Second)
	for {
		select {
		case failed = <-done:
			time.Sleep(10 * time.Millisecond)
		case <-deadline:
			t.Fatal("timed out")
		case <-time.After(5 * time.Millisecond):
			if p.CommitPoints()[tp(0)] != n {
				continue
			}
		}
		break
	}
	mu.Lock()
	defer mu.Unlock()
	out := map[int64]int{}
	for k, v := range calls {
		out[k] = v
	}
	return out, failed, p.CommitPoints()[tp(0)]
}

func TestRetryAttemptsBelowOneMeanOne(t *testing.T) {
	fail := func(ctx context.Context, r kt.Record) error {
		if r.Offset == 1 {
			return errors.New("always")
		}
		return nil
	}
	for _, attempts := range []int{-3, 0, 1} {
		calls, err, commit := runOne(t, 3, fail, Options{RetryAttempts: attempts})
		if calls[1] != 2 || err == nil || commit != 1 {
			t.Fatalf("RetryAttempts=%d: %d calls on the failing record, err %v, commit %d; want 2 calls (1 try + 1 retry)", attempts, calls[1], err, commit)
		}
	}
	calls, _, _ := runOne(t, 3, fail, Options{RetryAttempts: 3})
	if calls[1] != 4 {
		t.Fatalf("RetryAttempts=3: %d calls, want 4", calls[1])
	}
}

func TestRetrySucceedsAndBackoffIsCalledPerRetry(t *testing.T) {
	var mu sync.Mutex
	var waits []int
	seen := map[int64]int{}
	flaky := func(ctx context.Context, r kt.Record) error {
		mu.Lock()
		defer mu.Unlock()
		seen[r.Offset]++
		if r.Offset == 0 && seen[0] < 3 {
			return errors.New("transient")
		}
		return nil
	}
	backoff := func(n int) time.Duration {
		mu.Lock()
		waits = append(waits, n)
		mu.Unlock()
		return time.Millisecond
	}
	calls, err, commit := runOne(t, 2, flaky, Options{RetryAttempts: 5, Backoff: backoff})
	if err != nil || commit != 2 || calls[0] != 3 {
		t.Fatalf("err %v commit %d calls %v", err, commit, calls)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(waits) != 2 || waits[0] != 1 || waits[1] != 2 {
		t.Fatalf("Backoff called with %v, want [1 2]", waits)
	}
}

func TestOnHandlerErrorDropContinuesAndErrorStops(t *testing.T) {
	bad := errors.New("poison")
	h := func(ctx context.Context, r kt.Record) error {
		if r.Offset == 1 {
			return bad
		}
		return nil
	}
	var gotCause error
	var gotOffset int64 = -1
	drop := func(ctx context.Context, r kt.Record, err error) error {
		gotCause, gotOffset = err, r.Offset
		return nil
	}
	calls, err, commit := runOne(t, 4, h, Options{OnHandlerError: drop})
	if err != nil || commit != 4 || calls[2] != 1 || calls[3] != 1 {
		t.Fatalf("drop: err %v commit %d calls %v", err, commit, calls)
	}
	if !errors.Is(gotCause, bad) || gotOffset != 1 {
		t.Fatalf("hook saw %v at %d", gotCause, gotOffset)
	}
	other := errors.New("dead-letter queue down")
	_, err, commit = runOne(t, 4, h, Options{OnHandlerError: func(context.Context, kt.Record, error) error { return other }})
	if !errors.Is(err, other) || commit != 1 {
		t.Fatalf("hook error: err %v commit %d", err, commit)
	}
	_, err, commit = runOne(t, 4, h, Options{OnHandlerError: func(context.Context, kt.Record, error) error { panic("hook") }})
	var pe *PanicError
	if !errors.As(err, &pe) || commit != 1 {
		t.Fatalf("hook panic: err %v commit %d", err, commit)
	}
}

func TestEveryFailedTryIsLogged(t *testing.T) {
	ch := &countHandler{}
	h := func(ctx context.Context, r kt.Record) error {
		if r.Offset == 0 {
			return errors.New("nope")
		}
		return nil
	}
	_, err, _ := runOne(t, 1, h, Options{RetryAttempts: 2, Logger: slog.New(ch)})
	if err == nil || ch.count(slog.LevelWarn) != 3 || ch.count(slog.LevelError) != 1 {
		t.Fatalf("err %v, warn %d, error %d; want 3 warnings (one per try) and 1 error", err, ch.count(slog.LevelWarn), ch.count(slog.LevelError))
	}
}

func TestBackoffWaitEndsOnRevokeAndIsNotLiveness(t *testing.T) {
	failing := make(chan struct{}, 1)
	p := NewPool(context.Background(), func(ctx context.Context, r kt.Record) error {
		select {
		case failing <- struct{}{}:
		default:
		}
		return errors.New("fail")
	}, Options{RetryAttempts: 3, Backoff: func(int) time.Duration { return time.Hour }})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, 1))
	<-failing
	time.Sleep(20 * time.Millisecond)
	if stuck := p.Stuck(time.Millisecond); len(stuck) != 0 {
		t.Fatalf("a backoff wait counted as a stuck handler: %v", stuck)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	if _, err := p.Revoke(ctx, []kt.TopicPartition{tp(0)}); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("revoke waited %v for an hour-long backoff", time.Since(start))
	}
}

// Expire cancels only the in-flight call: the retry gets a live context and
// the partition keeps going.
func TestExpireCancelsCallAndRetryGetsFreshContext(t *testing.T) {
	started := make(chan struct{}, 1)
	var calls, liveRetry atomic.Int32
	h := func(ctx context.Context, r kt.Record) error {
		if calls.Add(1) == 1 {
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		if ctx.Err() == nil {
			liveRetry.Add(1)
		}
		return nil
	}
	p := NewPool(context.Background(), h, Options{RetryAttempts: 1})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, 3))
	<-started
	if got := p.Expire(0); len(got) != 1 || got[0] != tp(0) {
		t.Fatalf("expired %v", got)
	}
	eventually(t, 5*time.Second, func() bool { return calls.Load() == 4 }) // 1 expired + retry + 2 more
	if liveRetry.Load() != 3 {
		t.Fatalf("%d of 3 later calls had a live context", liveRetry.Load())
	}
	pts, err := p.Revoke(context.Background(), []kt.TopicPartition{tp(0)})
	if err != nil || pts[tp(0)] != 3 {
		t.Fatalf("commit point %v, err %v", pts, err)
	}
}

// A call that runs out its retries after expiring fails with an error that
// wraps context.DeadlineExceeded and the handler's own error; each call is
// expired once.
func TestExpiredCallErrorWrapsDeadlineExceeded(t *testing.T) {
	started := make(chan struct{}, 4)
	h := func(ctx context.Context, r kt.Record) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	errc := make(chan error, 1)
	p := NewPool(context.Background(), h, Options{RetryAttempts: 1, OnError: func(_ kt.TopicPartition, _ int64, err error) { errc <- err }})
	defer p.Close(context.Background())
	q := fetch.NewQueue()
	p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: 0}})
	q.Push(batch(1, 0, 0, 1))
	for i := 0; i < 2; i++ { // the first try and its retry
		<-started
		eventually(t, 5*time.Second, func() bool { return len(p.Expire(0)) == 1 })
	}
	select {
	case err := <-errc:
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, context.Canceled) {
			t.Fatalf("want DeadlineExceeded wrapping the handler's error, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no error reported")
	}
}

// Without metrics the worker reads no clock per record; with metrics, about
// one per record.
func TestClockReadsPerRecord(t *testing.T) {
	for _, tc := range []struct {
		name    string
		metrics bool
		max     int64
		min     int64
	}{{"no metrics", false, 40, 0}, {"metrics", true, 1 << 20, 1000}} {
		t.Run(tc.name, func(t *testing.T) {
			var reads, done atomic.Int64
			opts := Options{Now: func() time.Time { reads.Add(1); return time.Now() }}
			if tc.metrics {
				opts.Metrics = obs.New(obs.Nop{}, "t", "g")
			}
			p := NewPool(context.Background(), func(context.Context, kt.Record) error { done.Add(1); return nil }, opts)
			defer p.Close(context.Background())
			q := fetch.NewQueue()
			p.Assign([]PartitionSpec{{TP: tp(0), Queue: q, Gen: 1, Start: -1}})
			for b := 0; b < 10; b++ {
				q.Push(batch(1, 0, b*100, 100))
			}
			eventually(t, 5*time.Second, func() bool { return done.Load() == 1000 })
			if n := reads.Load(); n > tc.max || n < tc.min {
				t.Fatalf("%d clock reads for 1000 records (want %d..%d)", n, tc.min, tc.max)
			}
		})
	}
}
