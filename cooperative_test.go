package kago

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

// Cooperative-sticky (the default): when a member joins, the existing member
// revokes only the partitions that move, keeps processing the rest through
// the rebalance, and no partition is ever owned twice.
func TestCooperativeRevokesOnlyWhatMoves(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 6})
	produce(f, "orders", 6, 10)
	col := newCollector()
	var mu sync.Mutex
	var revokedA [][]TopicPartition
	cfgA := fastConfig(f, "g", "orders")
	cfgA.OnRevoked = func(_ context.Context, tps []TopicPartition) {
		mu.Lock()
		revokedA = append(revokedA, tps)
		mu.Unlock()
	}
	ownedA := trackOwned(&cfgA)
	start(t, cfgA, col)
	eventually(t, 10*time.Second, "A owns everything", func() bool { return ownedA.n() == 6 && col.count() == 60 })
	cfgB := fastConfig(f, "g", "orders")
	ownedB := trackOwned(&cfgB)
	start(t, cfgB, col)
	eventually(t, 15*time.Second, "balanced", func() bool { return f.Stable("g", 2) && ownedA.n() == 3 && ownedB.n() == 3 })
	mu.Lock()
	if len(revokedA) != 1 || len(revokedA[0]) != 3 {
		t.Fatalf("A revoked %v; cooperative rebalancing revokes only the 3 partitions that move, once", revokedA)
	}
	mu.Unlock()
	if p := f.Protocol("g"); p != "cooperative-sticky" {
		t.Fatalf("protocol %q", p)
	}
	if v := f.Violations("g"); len(v) > 0 {
		t.Fatal(v)
	}
	produce(f, "orders", 6, 10)
	eventually(t, 10*time.Second, "everything consumed", func() bool { return col.count() == 120 })
	coverage(t, col, f, "orders", 6)
}

// Partitions a member keeps are processed throughout a rebalance: while the
// partition that moves waits for its in-flight handler before it is revoked,
// the kept partition keeps flowing.
func TestCooperativeKeptPartitionsFlowDuringRebalance(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 2})
	col := newCollector()
	held := make(chan struct{})
	release := make(chan struct{})
	col.hook = func(ctx context.Context, r Record) error {
		if string(r.Value) == "hold" {
			close(held)
			<-release // ignores ctx: the revoke must wait for it
		}
		return nil
	}
	cfgA := fastConfig(f, "g", "orders")
	ownedA := trackOwned(&cfgA)
	start(t, cfgA, col)
	eventually(t, 10*time.Second, "A owns both", func() bool { return ownedA.n() == 2 })
	// With two members the sticky plan moves A's last partition, orders-1.
	f.Produce("orders", 1, kfake.Rec{Value: []byte("hold")})
	<-held
	start(t, fastConfig(f, "g", "orders"), newCollector())
	eventually(t, 5*time.Second, "rebalance under way", func() bool { return len(f.Members("g")) == 2 })
	time.Sleep(300 * time.Millisecond) // round one done: A is revoking orders-1
	f.Produce("orders", 0, kfake.Rec{Value: []byte("during")})
	eventually(t, 5*time.Second, "the kept partition flows while orders-1 is revoked", func() bool { return col.has("orders", 0, 0) })
	if ownedA.n() != 2 {
		t.Fatalf("A owns %d partitions; orders-1 must still be revoking", ownedA.n())
	}
	close(release)
	eventually(t, 10*time.Second, "balanced", func() bool { return f.Stable("g", 2) && ownedA.n() == 1 })
	if v := f.Violations("g"); len(v) > 0 {
		t.Fatal(v)
	}
}

// Eager range remains available: every member gives up everything on each
// rebalance.
func TestEagerRangeStillWorks(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 4})
	produce(f, "orders", 4, 10)
	col := newCollector()
	var revoked atomic.Int32
	cfgA := fastConfig(f, "g", "orders")
	cfgA.Assignor = Range()
	cfgA.OnRevoked = func(_ context.Context, tps []TopicPartition) { revoked.Add(int32(len(tps))) }
	ownedA := trackOwned(&cfgA)
	start(t, cfgA, col)
	eventually(t, 10*time.Second, "A owns everything", func() bool { return ownedA.n() == 4 && col.count() == 40 })
	cfgB := fastConfig(f, "g", "orders")
	cfgB.Assignor = Range()
	ownedB := trackOwned(&cfgB)
	start(t, cfgB, col)
	eventually(t, 15*time.Second, "balanced", func() bool { return f.Stable("g", 2) && ownedA.n() == 2 && ownedB.n() == 2 })
	if revoked.Load() != 4 || f.Protocol("g") != "range" {
		t.Fatalf("eager: A revoked %d partitions (want all 4), protocol %q", revoked.Load(), f.Protocol("g"))
	}
	produce(f, "orders", 4, 10)
	eventually(t, 10*time.Second, "everything consumed", func() bool { return col.count() == 80 })
	coverage(t, col, f, "orders", 4)
}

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
