package kago

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/work"
)

// At-least-once with Instant commits: each batch is saved as soon as its
// handlers finish, without waiting for CommitInterval.
func TestInstantCommitAtLeastOnce(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	produce(f, "t", 2, 10)
	cfg := fastConfig(f, "g", "t")
	cfg.CommitMode, cfg.CommitInterval = Instant, time.Hour
	col := newCollector()
	start(t, cfg, col)
	eventually(t, 10*time.Second, "saved per batch", func() bool {
		return col.count() == 20 && f.Committed("g", "t", 0) == 10 && f.Committed("g", "t", 1) == 10
	})
}

// Instant commits block only their own partition: a stuck handler on one
// partition does not hold back another partition's saves.
func TestInstantCommitNeverBlocksOtherPartitions(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	produce(f, "t", 2, 5)
	release := make(chan struct{})
	defer close(release)
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Partition == 0 && r.Offset == 2 {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil
	}
	cfg := fastConfig(f, "g", "t")
	cfg.CommitMode, cfg.CommitInterval = Instant, time.Hour
	start(t, cfg, col)
	eventually(t, 10*time.Second, "partition 1 saved while 0 is stuck", func() bool { return f.Committed("g", "t", 1) == 5 })
	produce(f, "t", 2, 5)
	eventually(t, 10*time.Second, "partition 1 keeps saving", func() bool { return f.Committed("g", "t", 1) == 10 })
	if c := f.Committed("g", "t", 0); c > 2 {
		t.Fatalf("partition 0 committed %d past its stuck record", c)
	}
}

// At-most-once, Periodic: an offset is committable on handoff and failed
// records are not retried; a failure with no hook stops Run, and the failed
// record is never redelivered.
func TestAtMostOncePeriodic(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	produce(f, "t", 1, 10)
	var calls atomic.Int32
	boom := errors.New("boom")
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 4 {
			calls.Add(1)
			return boom
		}
		return nil
	}
	cfg := fastConfig(f, "g", "t")
	cfg.Delivery, cfg.RetryAttempts = AtMostOnce, 5
	r := start(t, cfg, col)
	if err := r.wait(t, 10*time.Second); !errors.Is(err, boom) {
		t.Fatalf("want boom, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("at-most-once retried: %d calls", calls.Load())
	}
	if c := f.Committed("g", "t", 0); c != 5 {
		t.Fatalf("committed %d; the failed record was handed out, so 5 is saved", c)
	}
	col2 := newCollector()
	start(t, fastConfig(f, "g", "t"), col2)
	eventually(t, 10*time.Second, "rest consumed", func() bool { return col2.count() == 5 })
	if col2.has("t", 0, 4) {
		t.Fatal("at-most-once redelivered the failed record")
	}
}

// At-most-once, Instant: each batch's end offset is saved before any of its
// records is handed out.
func TestAtMostOnceInstantSavesBeforeHandoff(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	f.ProduceBatch("t", 0, kfake.BatchOpts{}, kfake.Rec{Value: []byte("a")}, kfake.Rec{Value: []byte("b")}, kfake.Rec{Value: []byte("c")})
	var atFirst atomic.Int64
	atFirst.Store(-2)
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 0 {
			atFirst.Store(f.Committed("g", "t", 0))
		}
		return nil
	}
	cfg := fastConfig(f, "g", "t")
	cfg.Delivery, cfg.CommitMode, cfg.CommitInterval = AtMostOnce, Instant, time.Hour
	start(t, cfg, col)
	eventually(t, 10*time.Second, "handled", func() bool { return col.count() == 3 })
	if atFirst.Load() != 3 {
		t.Fatalf("committed %d when the first record was handed out, want the batch end 3", atFirst.Load())
	}
}

// P2: OffsetCommit carries the leader epoch of the last processed record's
// batch, and follows a leader change.
func TestCommitCarriesLeaderEpoch(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 1})
	produce(f, "t", 1, 5)
	col := newCollector()
	start(t, fastConfig(f, "g", "t"), col)
	eventually(t, 10*time.Second, "first commit", func() bool { return f.Committed("g", "t", 0) == 5 })
	_, e1 := f.Leader("t", 0)
	if got := f.CommittedEpoch("g", "t", 0); got != e1 {
		t.Fatalf("committed epoch %d, want %d", got, e1)
	}
	leader, _ := f.Leader("t", 0)
	f.MoveLeader("t", 0, (leader+1)%3)
	_, e2 := f.Leader("t", 0)
	if e2 <= e1 {
		t.Fatalf("leader epoch did not advance: %d -> %d", e1, e2)
	}
	produce(f, "t", 1, 5)
	eventually(t, 10*time.Second, "second commit", func() bool { return f.Committed("g", "t", 0) == 10 })
	eventually(t, 5*time.Second, "epoch follows the new leader", func() bool { return f.CommittedEpoch("g", "t", 0) == e2 })
}

// A handler that honours its context and runs past RebalanceTimeout has that
// call cancelled; the retry succeeds and the member never leaves the group.
func TestHandlerTimeoutCancelsCallAndKeepsMembership(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 5)
	var first atomic.Bool
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 0 && first.CompareAndSwap(false, true) {
			<-ctx.Done() // stuck, but honours ctx
			return ctx.Err()
		}
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.SessionTimeout, cfg.RebalanceTimeout = 400*time.Millisecond, 400*time.Millisecond
	cfg.HeartbeatInterval = 50 * time.Millisecond
	r := start(t, cfg, col)
	ev := watch(r)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) })
	gen := f.Generation("g")
	eventually(t, 5*time.Second, "handler timeout", func() bool { return ev.has(HandlerTimeout) })
	eventually(t, 5*time.Second, "all handled after the retry", func() bool { return col.count() == 5 })
	time.Sleep(2 * cfg.SessionTimeout)
	if f.Generation("g") != gen || !f.Stable("g", 1) {
		t.Fatal("a cancelled call must not make the member leave")
	}
	select {
	case <-r.finished:
		t.Fatalf("Run returned %v", r.err)
	default:
	}
}

// A handler that times out on every try fails like any other: with no
// OnHandlerError, Run returns its error, which wraps context.DeadlineExceeded.
func TestHandlerTimeoutRunsOutOfRetries(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 3)
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.SessionTimeout, cfg.RebalanceTimeout = 400*time.Millisecond, 400*time.Millisecond
	cfg.HeartbeatInterval = 50 * time.Millisecond
	r := start(t, cfg, col)
	err := r.wait(t, 10*time.Second)
	var he *HandlerError
	if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &he) || he.Offset != 1 {
		t.Fatalf("want HandlerError at offset 1 wrapping DeadlineExceeded, got %v", err)
	}
	if got := f.Committed("g", "orders", 0); got != 1 {
		t.Fatalf("committed %d: only record 0 succeeded", got)
	}
}

func TestHandlerErrorStopsRunAndSavesCompleted(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 10)
	boom := errors.New("boom")
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 5 {
			return boom
		}
		return nil
	}
	r := start(t, fastConfig(f, "g", "orders"), col)
	err := r.wait(t, 10*time.Second)
	var he *HandlerError
	if !errors.Is(err, boom) || !errors.As(err, &he) || he.Offset != 5 {
		t.Fatalf("want HandlerError at offset 5 wrapping boom, got %v", err)
	}
	if got := f.Committed("g", "orders", 0); got != 5 {
		t.Fatalf("committed %d: records 0-4 succeeded, the failed record must not be saved", got)
	}
}

func TestPanicStopsRun(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 1)
	r := start(t, fastConfig(f, "g", "orders"), HandlerFunc(func(ctx context.Context, r Record) error { panic("bad") }))
	err := r.wait(t, 10*time.Second)
	var pe *work.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("want recovered panic, got %v", err)
	}
}

func TestRetryAttemptsAndBackoff(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 3)
	var attempts, waits atomic.Int32
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 1 && attempts.Add(1) < 3 {
			return errors.New("transient")
		}
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.RetryAttempts = 3
	cfg.Backoff = func(n int) time.Duration { waits.Add(1); return time.Duration(n) * 5 * time.Millisecond }
	start(t, cfg, col)
	eventually(t, 10*time.Second, "all three", func() bool { return col.count() == 3 })
	if attempts.Load() != 3 || waits.Load() != 2 {
		t.Fatalf("attempts %d, backoff waits %d; want 3 and 2", attempts.Load(), waits.Load())
	}
}

func TestDropSkipsPoisonRecordAndLogsThroughConfigLogger(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 4)
	var poison atomic.Int32
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if r.Offset == 1 {
			poison.Add(1)
			return errors.New("poison")
		}
		return nil
	}
	var logged strings.Builder
	var mu sync.Mutex
	cfg := fastConfig(f, "g", "orders")
	cfg.OnHandlerError = Drop
	cfg.Logger = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logged.Write(p)
	}), nil))
	r := start(t, cfg, col)
	eventually(t, 10*time.Second, "records after the poison one", func() bool { return col.has("orders", 0, 3) })
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if poison.Load() != 2 {
		t.Fatalf("poison record tried %d times, want 2 (try + default retry)", poison.Load())
	}
	if got := f.Committed("g", "orders", 0); got != 4 {
		t.Fatalf("committed %d, want 4: a dropped record counts as done", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(logged.String(), "dropping record") || strings.Count(logged.String(), "handler failed") < 2 {
		t.Fatalf("log does not show both failed tries and the drop:\n%s", logged.String())
	}
}

type writerFunc func([]byte) (int, error)

func (w writerFunc) Write(p []byte) (int, error) { return w(p) }

// memStore is an in-memory OffsetStore that fences by generation, as a
// database store would with a conditional write.
type memStore struct {
	mu      sync.Mutex
	offsets map[TopicPartition]int64
	gens    map[TopicPartition]int32
	loads   [][]TopicPartition
	saves   []savedCall
}

type savedCall struct {
	gen     Generation
	offsets map[TopicPartition]int64
}

var errStale = errors.New("stale generation")

func newMemStore(initial map[TopicPartition]int64) *memStore {
	s := &memStore{offsets: map[TopicPartition]int64{}, gens: map[TopicPartition]int32{}}
	for k, v := range initial {
		s.offsets[k] = v
	}
	return s
}

func (s *memStore) Load(ctx context.Context, tps []TopicPartition) (map[TopicPartition]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loads = append(s.loads, append([]TopicPartition(nil), tps...))
	out := map[TopicPartition]int64{}
	for _, tp := range tps {
		if off, ok := s.offsets[tp]; ok {
			out[tp] = off
		}
	}
	return out, nil
}

func (s *memStore) Save(ctx context.Context, gen Generation, offsets map[TopicPartition]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for tp := range offsets {
		if gen.ID < s.gens[tp] {
			return fmt.Errorf("%w: %d < %d", errStale, gen.ID, s.gens[tp])
		}
	}
	cp := map[TopicPartition]int64{}
	for tp, off := range offsets {
		s.offsets[tp] = off
		s.gens[tp] = gen.ID
		cp[tp] = off
	}
	s.saves = append(s.saves, savedCall{gen: gen, offsets: cp})
	return nil
}

func (s *memStore) nSaves() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.saves)
}

func (s *memStore) get(tp TopicPartition) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if off, ok := s.offsets[tp]; ok {
		return off
	}
	return -1
}

var o0 = TopicPartition{Topic: "orders", Partition: 0}

var o1 = TopicPartition{Topic: "orders", Partition: 1}

func TestOffsetStoreLoadAndIntervalSaves(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 2})
	produce(f, "orders", 2, 10)
	store := newMemStore(map[TopicPartition]int64{o0: 3})
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.Offsets = store
	start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 17 })
	if col.has("orders", 0, 2) || !col.has("orders", 0, 3) || !col.has("orders", 1, 0) {
		t.Fatal("Load must set start positions; missing partitions fall back to StartOffset")
	}
	store.mu.Lock()
	if len(store.loads) != 1 || len(store.loads[0]) != 2 {
		t.Fatalf("Load calls %v", store.loads)
	}
	store.mu.Unlock()
	eventually(t, 5*time.Second, "interval save", func() bool { return store.get(o0) == 10 && store.get(o1) == 10 })
	if f.Committed("g", "orders", 0) != -1 {
		t.Fatal("a custom store replaces the broker store: nothing may be committed to Kafka")
	}
	n := store.nSaves()
	time.Sleep(600 * time.Millisecond) // 6 commit intervals with nothing new
	if store.nSaves() != n {
		t.Fatalf("idle consumer saved %d more times; nothing moved", store.nSaves()-n)
	}
}

func TestOffsetStoreSavesOnRevokeAndShutdownWithGenerationFencing(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 2})
	produce(f, "orders", 2, 10)
	store := newMemStore(nil)
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.Offsets = store
	cfg.CommitInterval = time.Hour // only revoke and shutdown save
	var savesAtRevoke atomic.Int32
	savesAtRevoke.Store(-1)
	cfg.OnRevoked = func(ctx context.Context, tps []TopicPartition) {
		if savesAtRevoke.Load() == -1 {
			savesAtRevoke.Store(int32(store.nSaves()))
		}
	}
	a := start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 20 })
	cfgB := fastConfig(f, "g", "orders")
	cfgB.Offsets = store
	cfgB.CommitInterval = time.Hour
	start(t, cfgB, newCollector())
	eventually(t, 10*time.Second, "revoke", func() bool { return savesAtRevoke.Load() >= 0 })
	if savesAtRevoke.Load() != 1 {
		t.Fatalf("revoke must save before OnRevoked runs (saves at OnRevoked: %d)", savesAtRevoke.Load())
	}
	store.mu.Lock()
	first := store.saves[0]
	store.mu.Unlock()
	// Cooperative: only the partition that moves is revoked and saved.
	if len(first.offsets) != 1 || (first.offsets[o0] != 10 && first.offsets[o1] != 10) {
		t.Fatalf("revoke save %v", first.offsets)
	}
	// Stable alone also holds between the two cooperative rounds; wait for the
	// handover generation.
	eventually(t, 10*time.Second, "handover", func() bool {
		return f.Stable("g", 2) && f.Generation("g") > first.gen.ID
	})
	produce(f, "orders", 2, 1)
	eventually(t, 5*time.Second, "new records", func() bool { return col.has("orders", 0, 10) || col.has("orders", 1, 10) })
	before := store.nSaves()
	if err := a.stop(t); err != nil {
		t.Fatal(err)
	}
	if store.nSaves() <= before {
		t.Fatal("shutdown must save the commit points")
	}
	// a member that lost its partitions cannot overwrite the new owner's offsets
	store.mu.Lock()
	last := store.saves[len(store.saves)-1].gen
	store.mu.Unlock()
	stale := Generation{ID: first.gen.ID, MemberID: first.gen.MemberID}
	if last.ID <= stale.ID {
		t.Fatalf("generation did not advance: %d -> %d", stale.ID, last.ID)
	}
	if err := store.Save(context.Background(), stale, map[TopicPartition]int64{o0: 1}); !errors.Is(err, errStale) {
		t.Fatalf("stale-generation save must be rejected, got %v", err)
	}
}

func TestSkipRevokeCommit(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 5)
	store := newMemStore(nil)
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.Offsets = store
	cfg.CommitInterval = time.Hour
	cfg.SkipRevokeCommit = true
	r := start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 5 })
	r.stop(t)
	if store.nSaves() != 0 {
		t.Fatalf("SkipRevokeCommit: %d saves on shutdown", store.nSaves())
	}
}
