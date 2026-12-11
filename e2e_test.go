package kago

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/work"
)

func TestConsumeEverythingInOrderAndSaveOnShutdown(t *testing.T) {
	leak := goroutineCheck(t)
	f := newFake(t, 3, map[string]int32{"orders": 6})
	n := produce(f, "orders", 6, 50)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "all records", func() bool { return col.count() == n })
	col.inOrder(t)
	if err := r.stop(t); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
	for p := int32(0); p < 6; p++ {
		if got := f.Committed("g", "orders", p); got != 50 {
			t.Fatalf("partition %d committed %d, want 50 (next offset to read)", p, got)
		}
	}
	if len(f.Members("g")) != 0 {
		t.Fatal("member must leave the group on shutdown")
	}
	f.Close()
	leak()
}

func TestConnectionsScaleWithBrokersNotPartitions(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 30})
	produce(f, "orders", 30, 1)
	col := newCollector()
	start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "all records", func() bool { return col.count() == 30 })
	time.Sleep(200 * time.Millisecond)
	total := 0
	for b := int32(0); b < 3; b++ {
		total += f.ConnCount(b)
	}
	if total != 4 { // 3 fetch connections + 1 dedicated coordinator connection; the bootstrap one is closed
		t.Fatalf("%d connections for 30 partitions on 3 brokers, want 4", total)
	}
}

func TestTwoMembersRebalanceAtLeastOnce(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 6})
	produce(f, "orders", 6, 20)
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	a := start(t, cfg, col)
	eventually(t, 10*time.Second, "first batch", func() bool { return col.count() == 120 })
	gen := f.Generation("g")
	cfgB := cfg
	ownedB := trackOwned(&cfgB)
	start(t, cfgB, col)
	eventually(t, 10*time.Second, "two-member group", func() bool { return f.Stable("g", 2) && ownedB.n() == 3 })
	if f.Generation("g") <= gen {
		t.Fatal("adding a member must start a new generation")
	}
	produce(f, "orders", 6, 20)
	time.Sleep(100 * time.Millisecond)
	if err := a.stop(t); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "B takes over", func() bool { return f.Stable("g", 1) && ownedB.n() == 6 })
	produce(f, "orders", 6, 20)
	eventually(t, 10*time.Second, "everything consumed", func() bool { return col.count() == 360 })
	coverage(t, col, f, "orders", 6)
}

func TestRevokeWaitsForInFlightHandler(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 2})
	produce(f, "orders", 2, 1)
	var mu sync.Mutex
	var handlerEnd, revokedAt time.Time
	inHandler := make(chan struct{}, 2)
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		inHandler <- struct{}{}
		time.Sleep(400 * time.Millisecond) // ignores the cancelled ctx on purpose
		mu.Lock()
		handlerEnd = time.Now()
		mu.Unlock()
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.MaxWorkers = 1
	cfg.OnRevoked = func(ctx context.Context, tps []TopicPartition) {
		mu.Lock()
		if revokedAt.IsZero() {
			revokedAt = time.Now()
		}
		mu.Unlock()
	}
	start(t, cfg, col)
	<-inHandler
	cfgB := fastConfig(f, "g", "orders")
	start(t, cfgB, newCollector()) // triggers a rebalance while a handler is in flight
	eventually(t, 10*time.Second, "revoke", func() bool { mu.Lock(); defer mu.Unlock(); return !revokedAt.IsZero() })
	mu.Lock()
	defer mu.Unlock()
	if revokedAt.Before(handlerEnd) {
		t.Fatalf("OnRevoked ran %v before the in-flight handler returned", handlerEnd.Sub(revokedAt))
	}
}

func TestLeaderCrashRecoveryAndLeadershipReturn(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 3}) // p0->b0 (also coordinator), p1->b1, p2->b2
	produce(f, "orders", 3, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	ev := watch(r)
	eventually(t, 10*time.Second, "initial records", func() bool { return col.count() == 30 })
	gen := f.Generation("g")

	f.KillBroker(1)
	eventually(t, 5*time.Second, "broker down seen", func() bool { return ev.has(BrokerDown) })
	eventually(t, 5*time.Second, "partition parked", func() bool { return len(r.c.Health().Parked) == 1 && r.c.Health().State == Degraded })
	produce(f, "orders", 3, 10) // p0 and p2 keep flowing while p1 has no leader
	eventually(t, 5*time.Second, "unaffected partitions", func() bool { return col.has("orders", 0, 19) && col.has("orders", 2, 19) })

	f.ElectLeaders() // p1 moves to a live broker
	eventually(t, 10*time.Second, "p1 re-routed", func() bool { return col.has("orders", 1, 19) })
	eventually(t, 5*time.Second, "healthy again", func() bool { return r.c.Health().State == Healthy })

	if err := f.RestartBroker(1); err != nil {
		t.Fatal(err)
	}
	f.MoveLeader("orders", 1, 1) // preferred leader election moves it back
	before := len(f.FetchTimes(1))
	produce(f, "orders", 3, 10)
	eventually(t, 10*time.Second, "records after leadership returns", func() bool { return col.count() == 90 })
	eventually(t, 5*time.Second, "fetching from the returned leader", func() bool { return len(f.FetchTimes(1)) > before })
	coverage(t, col, f, "orders", 3)
	if f.Generation("g") != gen {
		t.Fatal("a leader move must not cause a rebalance")
	}
	col.mu.Lock()
	defer col.mu.Unlock()
	for k, n := range col.all {
		if n > 1 {
			t.Fatalf("%s handled %d times: positions must move with partitions", k, n)
		}
	}
}

func TestCoordinatorFailoverNoRebalance(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 3})
	col := newCollector()
	produce(f, "orders", 3, 1)
	r := start(t, fastConfig(f, "g", "orders"), col)
	ev := watch(r)
	// Wait until offsets are loaded and records flow, not just until the
	// group is stable: the move below must hit a running member.
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) && r.c.Health().Coordinator && col.count() == 3 })
	gen := f.Generation("g")
	f.MoveCoordinator("g", 2, 700*time.Millisecond) // the old coordinator now answers NOT_COORDINATOR
	time.Sleep(100 * time.Millisecond)
	produce(f, "orders", 3, 5)
	eventually(t, 600*time.Millisecond, "fetching continues while the coordinator loads", func() bool { return col.count() == 18 })
	eventually(t, 5*time.Second, "coordinator found again", func() bool { return ev.has(CoordinatorFound) && ev.count(CoordinatorFound) >= 2 })
	time.Sleep(300 * time.Millisecond)
	if !ev.has(CoordinatorLost) {
		t.Fatal("CoordinatorLost not reported")
	}
	if g := f.Generation("g"); g != gen {
		t.Fatalf("generation %d -> %d: coordinator failover inside the session timeout must not rebalance", gen, g)
	}
	eventually(t, 5*time.Second, "offsets saved via the new coordinator", func() bool { return f.Committed("g", "orders", 0) == 6 })
}

func TestWholeClusterRestartSameConsumerCarriesOn(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 3})
	produce(f, "orders", 3, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	ev := watch(r)
	eventually(t, 10*time.Second, "initial", func() bool { return col.count() == 30 })
	for b := int32(0); b < 3; b++ {
		f.KillBroker(b)
	}
	eventually(t, 5*time.Second, "unavailable", func() bool { return r.c.Health().State == Unavailable })
	time.Sleep(500 * time.Millisecond)
	for b := int32(0); b < 3; b++ {
		if err := f.RestartBroker(b); err != nil {
			t.Fatal(err)
		}
	}
	f.ElectLeaders()
	produce(f, "orders", 3, 10)
	eventually(t, 15*time.Second, "records after restart", func() bool { return col.count() == 60 })
	eventually(t, 5*time.Second, "healthy", func() bool { return r.c.Health().State == Healthy })
	coverage(t, col, f, "orders", 3)
	if !ev.has(BrokerDown) || !ev.has(CoordinatorLost) {
		t.Fatal("outage events missing")
	}
	select {
	case <-r.finished:
		t.Fatalf("Run returned during a short outage: %v", r.err)
	default:
	}
}

func TestMaxUnavailableReturnsErrUnavailable(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 2})
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.MaxUnavailable = 700 * time.Millisecond
	r := start(t, cfg, col)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) })
	f.KillBroker(0)
	f.KillBroker(1)
	err := r.wait(t, 10*time.Second)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if r.c.Health().State != Unavailable {
		t.Fatal("health must report Unavailable")
	}
}

func TestUnreachableAtStartupReturnsErrUnavailable(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	cfg := fastConfig(f, "g", "orders")
	f.Close()
	cfg.MaxUnavailable = 500 * time.Millisecond
	r := start(t, cfg, newCollector())
	if err := r.wait(t, 10*time.Second); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
}

func TestLivenessIdleOutageDoesNotLeave(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 3})
	cfg := fastConfig(f, "g", "orders")
	cfg.SessionTimeout, cfg.RebalanceTimeout = 400*time.Millisecond, 400*time.Millisecond
	r := start(t, cfg, newCollector())
	ev := watch(r)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) })
	gen := f.Generation("g")
	f.KillBroker(1) // its partition has no leader: handlers wait for data well past RebalanceTimeout
	time.Sleep(1200 * time.Millisecond)
	if ev.has(HandlerTimeout) || f.Generation("g") != gen || !f.Stable("g", 1) {
		t.Fatal("waiting for data must not count as a stuck handler")
	}
}

func TestLivenessStuckHandlerLeavesGroup(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	f.Produce("orders", 0, kfake.Rec{Value: []byte("slow")})
	release := make(chan struct{})
	var calls atomic.Int32
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		if calls.Add(1) == 1 {
			<-release // stuck, ignoring ctx
		}
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.SessionTimeout, cfg.RebalanceTimeout = 300*time.Millisecond, 300*time.Millisecond
	cfg.HeartbeatInterval = 50 * time.Millisecond
	r := start(t, cfg, col)
	ev := watch(r)
	eventually(t, 5*time.Second, "handler timeout", func() bool { return ev.has(HandlerTimeout) })
	eventually(t, 5*time.Second, "member left", func() bool { return len(f.Members("g")) == 0 })
	close(release)
	eventually(t, 10*time.Second, "rejoined and redelivered", func() bool { return f.Stable("g", 1) && calls.Load() >= 2 })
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

func TestMaxWorkersCapsConcurrencyKeepsOrder(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 6})
	n := produce(f, "orders", 6, 30)
	var cur, peak atomic.Int32
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		c := cur.Add(1)
		for {
			p := peak.Load()
			if c <= p || peak.CompareAndSwap(p, c) {
				break
			}
		}
		time.Sleep(200 * time.Microsecond)
		cur.Add(-1)
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.MaxWorkers = 2
	start(t, cfg, col)
	eventually(t, 10*time.Second, "all", func() bool { return col.count() == n })
	col.inOrder(t)
	if p := peak.Load(); p > 2 || p < 2 {
		t.Fatalf("peak concurrency %d, want exactly MaxWorkers=2", p)
	}
}

func TestTypedJSONAndDecodeError(t *testing.T) {
	type order struct {
		ID int `json:"id"`
	}
	f := newFake(t, 1, map[string]int32{"orders": 1})
	f.Produce("orders", 0, kfake.Rec{Value: []byte(`{"id":7}`)})
	f.Produce("orders", 0, kfake.Rec{Value: []byte(`not json`)})
	var got atomic.Int32
	r := start(t, fastConfig(f, "g", "orders"), Typed(JSON[order](), func(ctx context.Context, m Message[order]) error {
		got.Store(int32(m.Value.ID))
		return nil
	}))
	err := r.wait(t, 10*time.Second)
	var de *DecodeError
	if !errors.As(err, &de) || de.Offset != 1 || got.Load() != 7 {
		t.Fatalf("decoded %d, err %v", got.Load(), err)
	}
}

func TestPartitionCountChangeRejoins(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 2})
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	owned := trackOwned(&cfg)
	tune := fastTune()
	tune.metadataMaxAge = 200 * time.Millisecond
	startTuned(t, cfg, tune, col)
	eventually(t, 10*time.Second, "2 partitions", func() bool { return owned.n() == 2 })
	f.AddPartitions("orders", 4)
	eventually(t, 10*time.Second, "4 partitions", func() bool { return owned.n() == 4 })
	f.Produce("orders", 3, kfake.Rec{Value: []byte("new")})
	eventually(t, 5*time.Second, "new partition consumed", func() bool { return col.has("orders", 3, 0) })
}

func TestStartOffsetLatest(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 5)
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.StartOffset = Latest
	start(t, cfg, col)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) })
	time.Sleep(200 * time.Millisecond)
	f.Produce("orders", 0, kfake.Rec{Value: []byte("new")})
	eventually(t, 5*time.Second, "new record", func() bool { return col.has("orders", 0, 5) })
	if col.count() != 1 {
		t.Fatalf("Latest must skip old records, got %d", col.count())
	}
}

func TestResumeFromSavedOffsets(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "first run", func() bool { return col.count() == 10 })
	r.stop(t)
	produce(f, "orders", 1, 5)
	col2 := newCollector()
	start(t, fastConfig(f, "g", "orders"), col2)
	eventually(t, 10*time.Second, "second run", func() bool { return col2.count() == 5 })
	if col2.has("orders", 0, 9) || !col2.has("orders", 0, 10) {
		t.Fatal("restart must resume from the saved offset")
	}
}

func TestOffsetResetAfterDeletedData(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 5)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "first", func() bool { return col.count() == 5 })
	r.stop(t)
	produce(f, "orders", 1, 10)
	f.DeleteRecords("orders", 0, 12) // retention removed offsets 5-11 before the restart
	col2 := newCollector()
	r2 := start(t, fastConfig(f, "g", "orders"), col2)
	ev := watch(r2)
	eventually(t, 10*time.Second, "reset", func() bool { return col2.count() == 3 })
	if !col2.has("orders", 0, 12) || !ev.has(OffsetReset) {
		t.Fatal("must reset to the log start and emit OffsetReset")
	}
}

func TestSessionExpiryUnknownMemberRejoins(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 2})
	col := newCollector()
	var assigned atomic.Int32
	cfg := fastConfig(f, "g", "orders")
	cfg.OnAssigned = func(ctx context.Context, tps []TopicPartition) { assigned.Add(1) }
	r := start(t, cfg, col)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) })
	before := f.Members("g")[0]
	f.ExpireMembers("g")
	eventually(t, 10*time.Second, "rejoined with a new member ID", func() bool {
		ms := f.Members("g")
		return f.Stable("g", 1) && len(ms) == 1 && ms[0] != before && assigned.Load() >= 2
	})
	produce(f, "orders", 2, 3)
	eventually(t, 5*time.Second, "consuming after rejoin", func() bool { return col.count() == 6 })
	select {
	case <-r.finished:
		t.Fatalf("Run returned: %v", r.err)
	default:
	}
}

// Regression: a routing command that interrupted a fetcher's dial at startup
// was reported as BrokerDown + PartitionsParked although nothing failed.
func TestStartupEmitsNoFalseBrokerDown(t *testing.T) {
	for i := 0; i < 3; i++ {
		f := newFake(t, 3, map[string]int32{"orders": 6})
		r := start(t, fastConfig(f, "g", "orders"), newCollector())
		ev := watch(r)
		eventually(t, 10*time.Second, "joined", func() bool { return f.Stable("g", 1) })
		time.Sleep(300 * time.Millisecond)
		if ev.has(BrokerDown) || ev.has(PartitionsParked) {
			t.Fatalf("run %d: BrokerDown %v, PartitionsParked %v with every broker up", i, ev.has(BrokerDown), ev.has(PartitionsParked))
		}
		r.stop(t)
	}
}
