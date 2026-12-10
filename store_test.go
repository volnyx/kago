package kago

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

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
	eventually(t, 10*time.Second, "rebalanced", func() bool { return f.Stable("g", 2) })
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

func TestConfigValidationAndDefaults(t *testing.T) {
	h := HandlerFunc(func(context.Context, Record) error { return nil })
	if _, err := New(Config{}, h); err == nil {
		t.Fatal("empty config must fail")
	}
	if _, err := New(Config{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t"}, nil); err == nil {
		t.Fatal("nil handler must fail")
	}
	bad := []Config{
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: ""},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", HeartbeatInterval: time.Minute, SessionTimeout: time.Second},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", MaxWorkers: -1},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", FetchMinBytes: 100, FetchMaxBytes: 10},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", StartOffset: 7},
		{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t", CommitInterval: -time.Second},
	}
	for i, cfg := range bad {
		if _, err := New(cfg, h); err == nil {
			t.Fatalf("case %d must fail validation", i)
		}
	}
	c, err := New(Config{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t"}, h)
	if err != nil {
		t.Fatal(err)
	}
	d := c.cfg
	if d.ClientID != "kago" || d.CommitInterval != 5*time.Second || d.MaxUnavailable != 2*time.Minute || d.SessionTimeout != 45*time.Second ||
		d.HeartbeatInterval != 3*time.Second || d.RebalanceTimeout != 5*time.Minute || d.FetchMinBytes != 1 || d.FetchMaxWait != 500*time.Millisecond ||
		d.FetchMaxBytes != 50<<20 || d.PartitionMaxBytes != 1<<20 || d.MaxBufferedBytes != 64<<20 || d.MaxBufferedPerPartition != 4<<20 ||
		d.MaxWorkers != 0 || d.StartOffset != Earliest || d.SkipRevokeCommit || d.Offsets != nil {
		t.Fatalf("defaults %+v", d)
	}
	if c.Health().State != Unavailable {
		t.Fatal("before Run nothing is reachable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.Run(ctx)
	if err := c.Run(context.Background()); err == nil {
		t.Fatal("Run may be called once")
	}
}

func TestMiddlewareOrder(t *testing.T) {
	var order []string
	mw := func(name string) Middleware {
		return func(next Handler) Handler {
			return HandlerFunc(func(ctx context.Context, r Record) error {
				order = append(order, name)
				return next.Handle(ctx, r)
			})
		}
	}
	c, err := New(Config{Brokers: []string{"x:9092"}, GroupID: "g", Topic: "t"},
		HandlerFunc(func(context.Context, Record) error { order = append(order, "h"); return nil }), mw("outer"), mw("inner"))
	if err != nil {
		t.Fatal(err)
	}
	c.handler.Handle(context.Background(), Record{})
	if fmt.Sprint(order) != "[outer inner h]" {
		t.Fatalf("order %v", order)
	}
}

func TestDecodeFuncIsADecoder(t *testing.T) {
	var d Decoder[int] = DecodeFunc[int](func(b []byte) (int, error) { return len(b), nil })
	h := Typed(d, func(ctx context.Context, m Message[int]) error {
		if m.Value != 3 || m.Offset != 9 {
			return fmt.Errorf("got %+v", m)
		}
		return nil
	})
	if err := h.Handle(context.Background(), Record{Offset: 9, Value: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
}
