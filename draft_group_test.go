package kago

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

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
