package group

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/fetch"
	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/status"
	"github.com/volnyx/kago/internal/wire"
)

// assignCounts runs an Assignor over topics given as partition counts and
// regroups the result as member -> topic -> partitions.
func assignCounts(a Assignor, ms []Member, counts map[string]int32) map[string]map[string][]int32 {
	parts := map[string][]int32{}
	for t, n := range counts {
		for p := n - 1; p >= 0; p-- { // reversed: the assignor must sort
			parts[t] = append(parts[t], p)
		}
	}
	out := map[string]map[string][]int32{}
	for id, tps := range a.Assign(ms, parts) {
		out[id] = map[string][]int32{}
		for _, tp := range tps {
			out[id][tp.Topic] = append(out[id][tp.Topic], tp.Partition)
		}
	}
	return out
}

func TestRangeAssignorTable(t *testing.T) {
	cases := []struct {
		name    string
		members []Member
		parts   map[string]int32
		want    map[string]map[string][]int32
	}{
		{"even", []Member{{"a", []string{"t"}}, {"b", []string{"t"}}}, map[string]int32{"t": 4},
			map[string]map[string][]int32{"a": {"t": {0, 1}}, "b": {"t": {2, 3}}}},
		{"uneven: first gets extra", []Member{{"b", []string{"t"}}, {"a", []string{"t"}}, {"c", []string{"t"}}}, map[string]int32{"t": 7},
			map[string]map[string][]int32{"a": {"t": {0, 1, 2}}, "b": {"t": {3, 4}}, "c": {"t": {5, 6}}}},
		{"more members than partitions", []Member{{"a", []string{"t"}}, {"b", []string{"t"}}, {"c", []string{"t"}}}, map[string]int32{"t": 2},
			map[string]map[string][]int32{"a": {"t": {0}}, "b": {"t": {1}}, "c": {}}},
		{"known flaw: first member takes the extra on every topic", []Member{{"a", []string{"x", "y"}}, {"b", []string{"x", "y"}}},
			map[string]int32{"x": 3, "y": 3},
			map[string]map[string][]int32{"a": {"x": {0, 1}, "y": {0, 1}}, "b": {"x": {2}, "y": {2}}}},
		{"different subscriptions", []Member{{"a", []string{"x"}}, {"b", []string{"x", "y"}}}, map[string]int32{"x": 2, "y": 2},
			map[string]map[string][]int32{"a": {"x": {0}}, "b": {"x": {1}, "y": {0, 1}}}},
		{"unknown topic", []Member{{"a", []string{"gone"}}}, map[string]int32{},
			map[string]map[string][]int32{"a": {}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := assignCounts(Range{}, c.members, c.parts)
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %v want %v", got, c.want)
			}
		})
	}
}

func TestRangeAssignorProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for iter := 0; iter < 500; iter++ {
		nm := 1 + r.IntN(8)
		topics := map[string]int32{}
		for i := 0; i < 1+r.IntN(4); i++ {
			topics[fmt.Sprintf("t%d", i)] = int32(r.IntN(20))
		}
		var names []string
		for tn := range topics {
			names = append(names, tn)
		}
		var ms []Member
		for i := 0; i < nm; i++ {
			ms = append(ms, Member{ID: fmt.Sprintf("m%02d", r.IntN(1000)*100+i), Topics: names})
		}
		got := assignCounts(Range{}, ms, topics)
		for tn, n := range topics {
			seen := map[int32]int{}
			min, max := 1<<30, -1
			for _, m := range ms {
				ps := got[m.ID][tn]
				for _, p := range ps {
					seen[p]++
				}
				if len(ps) < min {
					min = len(ps)
				}
				if len(ps) > max {
					max = len(ps)
				}
			}
			for p := int32(0); p < n; p++ {
				if seen[p] != 1 {
					t.Fatalf("iter %d: %s-%d assigned %d times", iter, tn, p, seen[p])
				}
			}
			if len(seen) != int(n) {
				t.Fatalf("iter %d: unknown partitions assigned", iter)
			}
			if max-min > 1 {
				t.Fatalf("iter %d: topic %s member counts differ by %d", iter, tn, max-min)
			}
		}
	}
}

func tp(p int32) kt.TopicPartition { return kt.TopicPartition{Topic: "orders", Partition: p} }

func TestRouteTable(t *testing.T) {
	snap := &cluster.Snapshot{
		Brokers: map[int32]string{1: "b1", 2: "b2", 3: "b3"},
		Leaders: map[kt.TopicPartition]cluster.Leader{
			tp(0): {ID: 1}, tp(1): {ID: 2}, tp(2): {ID: 1}, tp(3): {ID: 3}, tp(4): {ID: 2}, tp(5): {ID: 3},
			tp(6): {ID: -1}, tp(7): {ID: 9}, // no leader; leader not in the broker list
		},
	}
	by, parked := route([]kt.TopicPartition{tp(0), tp(1), tp(2), tp(6), tp(7), tp(8)}, snap)
	want := map[int32][]kt.TopicPartition{1: {tp(0), tp(2)}, 2: {tp(1)}}
	if !reflect.DeepEqual(by, want) {
		t.Fatalf("byBroker %v want %v", by, want)
	}
	if !reflect.DeepEqual(parked, []kt.TopicPartition{tp(6), tp(7), tp(8)}) {
		t.Fatalf("parked %v", parked)
	}
	// C1 in the doc's example never touches B3
	if _, ok := by[3]; ok {
		t.Fatal("a broker leading nothing owned must not get a fetcher")
	}
}

// diffEnv builds a manager wired to a fake cluster without running the group protocol.
func diffEnv(t *testing.T) (*kfake.Cluster, *Manager) {
	t.Helper()
	f, err := kfake.New(kfake.Config{Brokers: 3, Topics: map[string]int32{"orders": 3}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	cl := cluster.New(cluster.Options{Seeds: f.Addrs(), Topics: []string{"orders"}, BackoffMin: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
		Conn: conn.Options{RequestTimeout: 2 * time.Second}})
	cl.Start(context.Background())
	t.Cleanup(cl.Close)
	<-cl.Ready()
	m := New(cl, status.New(16, nil), nil, Options{GroupID: "g", Topics: []string{"orders"},
		Fetch: fetch.Options{MaxWait: 50 * time.Millisecond, MinBytes: 1, MaxBytes: 1 << 20, PartitionMaxBytes: 1 << 20, PerPartitionCap: 1 << 20,
			ResetTimestamp: wire.TimestampEarliest, Budget: fetch.NewBudget(8 << 20)}})
	t.Cleanup(m.stopFetchers)
	return f, m
}

func waitSnapshot(t *testing.T, m *Manager, cond func(*cluster.Snapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		m.cl.Invalidate()
		if s := m.cl.Snapshot(); s != nil && cond(s) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("snapshot condition not met")
}

// settle runs the stable loop's routing work (reports, snapshots, reroute) until cond holds.
func settle(t *testing.T, m *Manager, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range m.mb.Drain() {
			m.onReport(r)
		}
		m.reroute()
		if cond() {
			return
		}
		m.cl.Invalidate()
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("routing did not settle")
}

func TestRerouteDiffMovesPartitionWithPosition(t *testing.T) {
	f, m := diffEnv(t)
	for i := 0; i < 5; i++ {
		f.Produce("orders", 0, kfake.Rec{Value: []byte("x")})
	}
	for p := int32(0); p < 3; p++ {
		m.owned[tp(p)] = &owned{tp: tp(p), queue: fetch.NewQueue(), broker: -1, offset: 0}
	}
	m.reroute()
	if len(m.fetchers) != 3 || m.owned[tp(0)].broker != 0 {
		t.Fatalf("fetchers %d, p0 on %d", len(m.fetchers), m.owned[tp(0)].broker)
	}
	q := m.owned[tp(0)].queue
	deadline := time.Now().Add(3 * time.Second)
	for q.Len() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	f.MoveLeader("orders", 0, 2)
	waitSnapshot(t, m, func(s *cluster.Snapshot) bool { return s.Leaders[tp(0)].ID == 2 })
	settle(t, m, func() bool { return m.owned[tp(0)].broker == 2 })
	if _, ok := m.fetchers[0]; ok {
		t.Fatal("broker 0's fetcher owns nothing now and must stop")
	}
	moved := m.fetchers[2].Revoke([]kt.TopicPartition{tp(0)})
	if len(moved) != 1 || moved[0].Offset != 5 {
		t.Fatalf("position did not travel with the partition: %+v", moved)
	}
}

func TestRerouteParksThenPlaces(t *testing.T) {
	f, m := diffEnv(t)
	for p := int32(0); p < 3; p++ {
		m.owned[tp(p)] = &owned{tp: tp(p), queue: fetch.NewQueue(), broker: -1, offset: 0}
	}
	m.reroute()
	f.KillBroker(1) // leads p1
	waitSnapshot(t, m, func(s *cluster.Snapshot) bool { return s.Leaders[tp(1)].ID == -1 })
	settle(t, m, func() bool { return m.owned[tp(1)].broker == -1 })
	if h := m.st.Health(); len(h.Parked) != 1 || h.Parked[0] != tp(1) {
		t.Fatalf("health parked %v", h.Parked)
	}
	f.ElectLeaders()
	settle(t, m, func() bool { b := m.owned[tp(1)].broker; return b >= 0 && b != 1 })
}
