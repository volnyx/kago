package kago

import (
	"context"
	"errors"
	"sort"
	"strings"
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

// roundRobin deals partitions of every topic to members in turn.
type roundRobin struct{}

func (roundRobin) Name() string { return "roundrobin-test" }

func (roundRobin) Assign(members []GroupMember, partitions map[string]int32) map[string][]TopicPartition {
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	out := map[string][]TopicPartition{}
	topics := make([]string, 0, len(partitions))
	for t := range partitions {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	i := 0
	for _, t := range topics {
		for p := int32(0); p < partitions[t]; p++ {
			m := members[i%len(members)]
			out[m.ID] = append(out[m.ID], TopicPartition{Topic: t, Partition: p})
			i++
		}
	}
	return out
}

// M1: a custom assignor runs end to end; its plan decides who owns what.
func TestCustomAssignorEndToEnd(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 4})
	produce(f, "t", 4, 10)
	col := newCollector()
	var mu sync.Mutex
	owned := map[string][]int32{}
	mk := func(name string) Config {
		cfg := fastConfig(f, "g", "t")
		cfg.Assignor = roundRobin{}
		cfg.OnAssigned = func(_ context.Context, tps []TopicPartition) {
			mu.Lock()
			defer mu.Unlock()
			for _, tp := range tps {
				owned[name] = append(owned[name], tp.Partition)
			}
		}
		cfg.OnRevoked = func(_ context.Context, tps []TopicPartition) { // cooperative: only what moves
			mu.Lock()
			defer mu.Unlock()
			for _, tp := range tps {
				for i, p := range owned[name] {
					if p == tp.Partition {
						owned[name] = append(owned[name][:i], owned[name][i+1:]...)
						break
					}
				}
			}
		}
		return cfg
	}
	start(t, mk("a"), col)
	start(t, mk("b"), col)
	eventually(t, 15*time.Second, "stable with 2 members and everything consumed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return f.Stable("g", 2) && col.count() == 40 && len(owned["a"]) == 2 && len(owned["b"]) == 2
	})
	mu.Lock()
	defer mu.Unlock()
	for name, ps := range owned { // round-robin: each member owns alternating partitions
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
		if ps[1]-ps[0] != 2 {
			t.Fatalf("%s owns %v; round-robin should alternate", name, ps)
		}
	}
}

// M1: members of one group with different assignors cannot both join; the
// rejected one gets a clear fatal error.
func TestMismatchedAssignorsRejected(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	start(t, fastConfig(f, "g", "t"), newCollector()) // cooperative-sticky
	eventually(t, 10*time.Second, "first member stable", func() bool { return f.Stable("g", 1) })
	cfg := fastConfig(f, "g", "t")
	cfg.Assignor = roundRobin{}
	r := start(t, cfg, newCollector())
	err := r.wait(t, 15*time.Second)
	var ke *Error
	if !errors.As(err, &ke) || ke.Name != "INCONSISTENT_GROUP_PROTOCOL" || !strings.Contains(err.Error(), "Assignor") {
		t.Fatalf("want INCONSISTENT_GROUP_PROTOCOL with a hint, got %v", err)
	}
}

// badAssignor hands one partition to both members.
type badAssignor struct{}

func (badAssignor) Name() string { return "bad-test" }

func (badAssignor) Assign(members []GroupMember, partitions map[string]int32) map[string][]TopicPartition {
	out := map[string][]TopicPartition{}
	for _, m := range members {
		out[m.ID] = []TopicPartition{{Topic: "t", Partition: 0}}
	}
	return out
}

// M1: an invalid plan is rejected and cooperative-sticky is used, so nothing is consumed twice
// in parallel and nothing is left out.
func TestInvalidAssignorPlanFallsBack(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	produce(f, "t", 2, 5)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.Assignor = badAssignor{}
	start(t, cfg, col)
	start(t, cfg, col)
	eventually(t, 15*time.Second, "everything consumed under the fallback", func() bool { return f.Stable("g", 2) && col.count() == 10 })
	coverage(t, col, f, "t", 2)
}

// R1: members of one group subscribing to different topics each get their
// topics' partitions, whichever member leads.
func TestMixedSubscriptionsAllAssigned(t *testing.T) {
	for _, eager := range []bool{false, true} {
		f := newFake(t, 3, map[string]int32{"a": 3, "b": 3})
		produce(f, "a", 3, 20)
		produce(f, "b", 3, 20)
		ca, cb := newCollector(), newCollector()
		cfgA, cfgB := fastConfig(f, "g", "a"), fastConfig(f, "g", "b")
		if eager {
			cfgA.Assignor, cfgB.Assignor = Range(), Range()
		}
		start(t, cfgA, ca)
		start(t, cfgB, cb)
		eventually(t, 15*time.Second, "both topics fully consumed", func() bool { return ca.count() == 60 && cb.count() == 60 })
		coverage(t, ca, f, "a", 3)
		coverage(t, cb, f, "b", 3)
		if v := f.Violations("g"); len(v) > 0 {
			t.Fatalf("eager=%v: %v", eager, v)
		}
	}
}

// R2: a static member that restarts within SessionTimeout keeps its
// partitions, and the group does not rebalance: the other member never loses
// its partitions.
func TestStaticRestartDoesNotRebalance(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 6})
	produce(f, "t", 6, 10)
	col := newCollector()
	var revokesB atomic.Int32
	cfgA := fastConfig(f, "g", "t")
	cfgA.InstanceID, cfgA.SessionTimeout, cfgA.RebalanceTimeout = "pod-a", 5*time.Second, 5*time.Second
	cfgB := fastConfig(f, "g", "t")
	cfgB.SessionTimeout, cfgB.RebalanceTimeout = 5*time.Second, 5*time.Second
	cfgB.OnRevoked = func(context.Context, []TopicPartition) { revokesB.Add(1) }
	a := start(t, cfgA, col)
	start(t, cfgB, col)
	eventually(t, 15*time.Second, "group stable with 2 members", func() bool { return f.Stable("g", 2) && col.count() == 60 })
	before := f.Rebalances("g")
	if err := a.stop(t); err != nil {
		t.Fatal(err)
	}
	start(t, cfgA, col) // same InstanceID, well within SessionTimeout
	produce(f, "t", 6, 10)
	eventually(t, 15*time.Second, "all records after the restart", func() bool { return col.count() == 120 })
	if after := f.Rebalances("g"); after != before {
		t.Fatalf("static restart triggered %d rebalance(s)", after-before)
	}
	if n := revokesB.Load(); n != 0 {
		t.Fatalf("the other member lost its partitions %d time(s)", n)
	}
	coverage(t, col, f, "t", 6)
}

// R2: two live processes with one InstanceID: the older one is fenced with an
// actionable error.
func TestDuplicateInstanceIDIsFenced(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	cfg := fastConfig(f, "g", "t")
	cfg.InstanceID = "pod-a"
	first := start(t, cfg, newCollector())
	eventually(t, 10*time.Second, "first member stable", func() bool { return f.Stable("g", 1) })
	start(t, cfg, newCollector())
	err := first.wait(t, 15*time.Second)
	if !errors.Is(err, ErrFencedInstanceID) || !strings.Contains(err.Error(), "InstanceID") {
		t.Fatalf("want ErrFencedInstanceID with a hint, got %v", err)
	}
}

// R5: a member cut off from the coordinator for longer than SessionTimeout
// stops processing (MembershipLost) instead of running in parallel with the
// partitions' new owner.
func TestZombieMemberSelfFences(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 6})
	coord := f.Addrs()[0]
	var mu sync.Mutex
	lastA := time.Time{}
	handledByB := map[int32]bool{}
	var cutAt time.Time
	hA := HandlerFunc(func(ctx context.Context, r Record) error {
		mu.Lock()
		lastA = time.Now()
		mu.Unlock()
		return nil
	})
	hB := HandlerFunc(func(ctx context.Context, r Record) error {
		mu.Lock()
		if !cutAt.IsZero() && time.Now().After(cutAt) {
			handledByB[r.Partition] = true
		}
		mu.Unlock()
		return nil
	})
	part := newPartitioner()
	cfgA := fastConfig(f, "g", "t")
	cfgA.Dial = part.Dial
	cfgB := fastConfig(f, "g", "t")
	a := start(t, cfgA, hA)
	ev := watch(a)
	start(t, cfgB, hB)
	eventually(t, 15*time.Second, "group stable", func() bool { return f.Stable("g", 2) })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // steady traffic on every partition
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				produce(f, "t", 6, 1)
			}
		}
	}()
	defer func() { close(stop); wg.Wait() }()
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	cutAt = time.Now()
	mu.Unlock()
	part.Cut(coord)
	fenceBy := cutAt.Add(cfgA.SessionTimeout + 700*time.Millisecond)
	eventually(t, 10*time.Second, "A reports MembershipLost", func() bool { return ev.has(MembershipLost) })
	eventually(t, 15*time.Second, "B handles every partition", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(handledByB) == 6
	})
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if lastA.After(fenceBy) {
		t.Fatalf("the cut-off member was still handling records %v after the cut (session %v)", lastA.Sub(cutAt), cfgA.SessionTimeout)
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
