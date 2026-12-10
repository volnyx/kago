package kago

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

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
