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

// A handler stuck past RebalanceTimeout while a rebalance starts must not
// block the group: the new member gets partitions within the timeout, and
// everything is eventually handled.
func TestChaosSlowHandlerAcrossRebalance(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 4})
	produce(f, "t", 4, 20)
	col := newCollector()
	release := make(chan struct{})
	var once sync.Once
	slow := HandlerFunc(func(ctx context.Context, r Record) error {
		if r.Partition == 0 && r.Offset == 5 {
			once.Do(func() { <-release }) // ignores ctx: the worst case
		}
		return col.Handle(ctx, r)
	})
	cfgA := fastConfig(f, "g", "t")
	start(t, cfgA, slow)
	eventually(t, 10*time.Second, "A stable", func() bool { return f.Stable("g", 1) })
	time.Sleep(200 * time.Millisecond) // A is now stuck on t-0 offset 5
	joined := time.Now()
	var gotB atomic.Bool
	cfgB := fastConfig(f, "g", "t")
	cfgB.OnAssigned = func(_ context.Context, tps []TopicPartition) {
		if len(tps) > 0 {
			gotB.Store(true)
		}
	}
	start(t, cfgB, col)
	eventually(t, cfgA.RebalanceTimeout+4*time.Second, "B gets partitions despite A's stuck handler", gotB.Load)
	if d := time.Since(joined); d > cfgA.RebalanceTimeout+3*time.Second {
		t.Fatalf("rebalance took %v with RebalanceTimeout %v", d, cfgA.RebalanceTimeout)
	}
	close(release)
	eventually(t, 20*time.Second, "everything handled", func() bool { return col.count() == 80 })
	coverage(t, col, f, "t", 4)
}

// Shutting down under continuous load returns in time and never commits an
// offset past what was handled.
func TestChaosShutdownUnderLoad(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 6})
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.ShutdownTimeout = 2 * time.Second
	r := start(t, cfg, HandlerFunc(func(ctx context.Context, rec Record) error {
		time.Sleep(time.Millisecond)
		return col.Handle(ctx, rec)
	}))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			f.Produce("t", int32(i%6), kfake.Rec{Value: []byte("v")})
			time.Sleep(200 * time.Microsecond)
		}
	}()
	eventually(t, 10*time.Second, "consuming under load", func() bool { return col.count() > 500 })
	begin := time.Now()
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(begin); d > cfg.ShutdownTimeout+500*time.Millisecond {
		t.Fatalf("shutdown under load took %v", d)
	}
	close(stop)
	wg.Wait()
	for p := int32(0); p < 6; p++ {
		c := f.Committed("g", "t", p)
		for off := int64(0); off < c; off++ {
			if !col.has("t", p, off) {
				t.Fatalf("t-%d committed %d but offset %d was never handled", p, c, off)
			}
		}
	}
}

// A single record larger than MaxBatchBytes but within MaxBufferedBytes
// (uncompressed) is delivered on its own, and later records follow: no
// deadlock on the byte budget.
func TestChaosRecordLargerThanBatch(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	f.Produce("t", 0, kfake.Rec{Value: make([]byte, 3<<20)})
	produce(f, "t", 1, 10)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.MaxBufferedBytes, cfg.MaxBatchBytes = 4<<20, 1<<20
	cfg.PartitionMaxBytes = 256 << 10
	start(t, cfg, col)
	eventually(t, 15*time.Second, "big record and the rest handled", func() bool { return col.count() == 11 })
}

// Garbage on the wire (a wrong correlation ID, a truncated frame, an HTTP
// reply's 1.1 GiB "size") closes that connection and consumption recovers.
func TestChaosGarbageFramesRecover(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 3})
	produce(f, "t", 3, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "t"), col)
	eventually(t, 10*time.Second, "first batch", func() bool { return col.count() == 30 })
	for id := int32(0); id < 3; id++ {
		f.InjectGarbage(id, kfake.WrongCorrelation, kfake.TruncatedFrame, kfake.HugeSize)
	}
	produce(f, "t", 3, 10)
	eventually(t, 20*time.Second, "every broken response was served", func() bool {
		return f.PendingGarbage(0)+f.PendingGarbage(1)+f.PendingGarbage(2) == 0
	})
	produce(f, "t", 3, 10)
	eventually(t, 20*time.Second, "recovered after garbage", func() bool { return col.count() == 90 })
	select {
	case <-r.finished:
		t.Fatalf("Run returned: %v", r.err)
	default:
	}
}

// A coordinator that answers COORDINATOR_LOAD_IN_PROGRESS for seconds does
// not stop consumption and does not cause a rebalance.
func TestChaosCoordinatorLoadingForSeconds(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 3})
	produce(f, "t", 3, 10)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.SessionTimeout, cfg.RebalanceTimeout = 5*time.Second, 5*time.Second
	start(t, cfg, col)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) && col.count() == 30 })
	before := f.Rebalances("g")
	f.MoveCoordinator("g", 1, 3*time.Second)
	produce(f, "t", 3, 10)
	eventually(t, 2*time.Second, "records keep flowing while the coordinator loads", func() bool { return col.count() == 60 })
	eventually(t, 15*time.Second, "commits resume after loading", func() bool {
		for p := int32(0); p < 3; p++ {
			if f.Committed("g", "t", p) != 20 {
				return false
			}
		}
		return true
	})
	if after := f.Rebalances("g"); after != before {
		t.Fatalf("coordinator loading caused %d rebalance(s)", after-before)
	}
}

// A rebalance that starts while a worker waits out a long Backoff is not held
// up by that wait, and the failing record is still handled.
func TestChaosRebalanceDuringBackoffWait(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	produce(f, "t", 2, 5)
	col := newCollector()
	var failed atomic.Bool
	h := HandlerFunc(func(ctx context.Context, r Record) error {
		if r.Partition == 0 && r.Offset == 2 && failed.CompareAndSwap(false, true) {
			return errors.New("transient")
		}
		return col.Handle(ctx, r)
	})
	cfg := fastConfig(f, "g", "t")
	cfg.Backoff = func(int) time.Duration { return 10 * time.Second }
	start(t, cfg, h)
	eventually(t, 10*time.Second, "the first try failed", failed.Load)
	time.Sleep(100 * time.Millisecond) // now inside the 10 s backoff
	joined := time.Now()
	var gotB atomic.Bool
	cfgB := fastConfig(f, "g", "t")
	cfgB.OnAssigned = func(_ context.Context, tps []TopicPartition) {
		if len(tps) > 0 {
			gotB.Store(true)
		}
	}
	start(t, cfgB, h)
	eventually(t, 5*time.Second, "rebalance completes during the backoff", gotB.Load)
	if d := time.Since(joined); d > 3*time.Second {
		t.Fatalf("rebalance waited %v behind a 10 s backoff", d)
	}
	eventually(t, 15*time.Second, "the failed record is handled", func() bool { return col.has("t", 0, 2) })
}

// A coordinator loading for longer than SessionTimeout is not a lost
// membership: no self-fence, no rebalance.
func TestChaosCoordinatorLoadingLongerThanSession(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 3})
	produce(f, "t", 3, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "t"), col) // SessionTimeout 1.5 s
	ev := watch(r)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) && col.count() == 30 })
	before := f.Rebalances("g")
	f.MoveCoordinator("g", 1, 3*time.Second)
	time.Sleep(4 * time.Second)
	if ev.has(MembershipLost) {
		t.Fatal("self-fenced while the coordinator was only loading")
	}
	if after := f.Rebalances("g"); after != before {
		t.Fatalf("coordinator loading caused %d rebalance(s)", after-before)
	}
}
