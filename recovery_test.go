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
)

// R7: bootstrap works, but the brokers advertise a host this client cannot
// resolve: the consumer says so, naming the address and advertised.listeners.
func TestAdvertisedListenerUnreachableIsReported(t *testing.T) {
	f, err := kfake.New(kfake.Config{Brokers: 1, Topics: map[string]int32{"t": 1}, AdvertiseHost: "kago-broker.invalid"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	r := start(t, fastConfig(f, "g", "t"), newCollector())
	ev := watch(r)
	eventually(t, 10*time.Second, "AdvertisedUnreachable reported", func() bool { return ev.has(AdvertisedUnreachable) })
	time.Sleep(time.Second) // retries keep failing; the report must not repeat
	ev.mu.Lock()
	defer ev.mu.Unlock()
	for _, e := range ev.es {
		if e.Kind == AdvertisedUnreachable {
			msg := e.Err.Error()
			if !strings.Contains(msg, "kago-broker.invalid") || !strings.Contains(msg, "advertised.listeners") {
				t.Fatalf("event lacks the address or the hint: %s", msg)
			}
			if n := ev.countLocked(AdvertisedUnreachable); n != 1 {
				t.Fatalf("reported %d times, want once", n)
			}
			return
		}
	}
}

// countingHandler counts log records at or above warn level.
type countingHandler struct {
	mu   sync.Mutex
	warn int
	msgs map[string]int
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn {
		h.mu.Lock()
		h.warn++
		if h.msgs == nil {
			h.msgs = map[string]int{}
		}
		h.msgs[r.Message]++
		h.mu.Unlock()
	}
	return nil
}

func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *countingHandler) WithGroup(string) slog.Handler { return h }

func (h *countingHandler) snapshot() (int, map[string]int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	m := map[string]int{}
	for k, v := range h.msgs {
		m[k] = v
	}
	return h.warn, m
}

// S3: a full-cluster outage with dozens of retries produces a handful of
// warn-level lines (state transitions), not one per retry.
func TestOutageDoesNotStormLogs(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 6})
	produce(f, "t", 6, 5)
	col := newCollector()
	h := &countingHandler{}
	cfg := fastConfig(f, "g", "t")
	cfg.Logger = slog.New(h)
	cfg.MaxUnavailable = time.Minute
	start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 30 })
	before, _ := h.snapshot()
	f.KillBroker(0) // the whole cluster, coordinator included
	f.KillBroker(1)
	f.KillBroker(2)
	time.Sleep(3 * time.Second) // ~30-300 retries at the test backoff of 10-100 ms
	after, msgs := h.snapshot()
	if n := after - before; n > 12 {
		t.Fatalf("%d warn+ log lines during a 3 s outage: %v", n, msgs)
	}
	t.Logf("warn+ lines during the outage: %d %v", after-before, msgs)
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

func TestHealthAndEventsDuringBrokerOutage(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 2}) // p0 -> b0 (coordinator), p1 -> b1
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	ev := watch(r)
	eventually(t, 10*time.Second, "healthy", func() bool { return r.c.Health().State == Healthy && len(r.c.Health().Brokers) == 2 })
	if !ev.has(Rebalanced) || !ev.has(CoordinatorFound) {
		t.Fatal("startup events missing")
	}
	f.KillBroker(1)
	eventually(t, 5*time.Second, "degraded", func() bool {
		h := r.c.Health()
		return h.State == Degraded && len(h.Parked) == 1 && h.Parked[0] == o1
	})
	if !ev.has(BrokerDown) || !ev.has(PartitionsParked) {
		t.Fatal("outage events missing")
	}
	f.RestartBroker(1)
	f.MoveLeader("orders", 1, 1)
	eventually(t, 5*time.Second, "recovered", func() bool { return r.c.Health().State == Healthy && ev.has(BrokerUp) })
}

func TestEventsUnreadNeverBlock(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	r := start(t, cfg, col)    // nobody reads Events()
	for i := 0; i < 300; i++ { // far more events than the buffer holds
		r.c.tracker.Emit(Rebalanced, nil, nil)
	}
	produce(f, "orders", 1, 5)
	eventually(t, 10*time.Second, "consumption unaffected", func() bool { return col.count() == 5 })
	var dropped bool
	for i := 0; i < 400; i++ {
		select {
		case e := <-r.c.Events():
			if e.Kind == EventsDropped {
				dropped = true
			}
		default:
		}
	}
	r.c.tracker.Emit(Rebalanced, nil, nil)
	for {
		select {
		case e := <-r.c.Events():
			if e.Kind == EventsDropped {
				dropped = true
			}
			continue
		default:
		}
		break
	}
	if !dropped {
		t.Fatal("dropped events must be reported")
	}
}

func TestGoroutinesReleasedAfterFailureScenario(t *testing.T) {
	leak := goroutineCheck(t)
	f, err := kfake.New(kfake.Config{Brokers: 2, Topics: map[string]int32{"orders": 2}})
	if err != nil {
		t.Fatal(err)
	}
	produce(f, "orders", 2, 5)
	col := newCollector()
	c, _ := New(fastConfig(f, "g", "orders"), col)
	c.tune = fastTune()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 10 })
	f.KillBroker(1)
	time.Sleep(200 * time.Millisecond)
	f.ElectLeaders()
	time.Sleep(200 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	f.Close()
	leak()
}
