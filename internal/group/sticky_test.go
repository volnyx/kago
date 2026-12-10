package group

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/volnyx/kago/internal/kt"
)

// checkPlan verifies a cooperative-sticky plan: every partition of a topic
// with subscribers goes to exactly one subscribed member, and no single move
// would improve balance.
func checkPlan(t *testing.T, ms []Member, counts map[string]int32, plan map[string][]kt.TopicPartition) {
	t.Helper()
	if err := validPlan(ms, counts, plan); err != nil {
		t.Fatal(err)
	}
	subs := map[string]map[string]bool{}
	subscribed := map[string]bool{}
	for _, m := range ms {
		subs[m.ID] = map[string]bool{}
		for _, tn := range m.Topics {
			subs[m.ID][tn] = true
			subscribed[tn] = true
		}
	}
	n := 0
	for tn, c := range counts {
		if subscribed[tn] {
			n += int(c)
		}
	}
	got := 0
	for _, tps := range plan {
		got += len(tps)
	}
	if got != n {
		t.Fatalf("assigned %d partitions, want %d", got, n)
	}
	for a, tps := range plan {
		for _, tp := range tps {
			for b := range plan {
				if b != a && subs[b][tp.Topic] && len(plan[a]) > len(plan[b])+1 {
					t.Fatalf("unbalanced: %s holds %d, %s (subscribed to %s) holds %d", a, len(plan[a]), b, tp.Topic, len(plan[b]))
				}
			}
		}
	}
}

func ownedFrom(plan map[string][]kt.TopicPartition, ms []Member) []Member {
	out := make([]Member, len(ms))
	for i, m := range ms {
		m.Owned = append([]kt.TopicPartition(nil), plan[m.ID]...)
		out[i] = m
	}
	return out
}

func TestCooperativeStickyProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for iter := 0; iter < 400; iter++ {
		counts := map[string]int32{}
		var topics []string
		for i := 0; i < 1+r.IntN(4); i++ {
			tn := fmt.Sprintf("t%d", i)
			counts[tn] = int32(r.IntN(24))
			topics = append(topics, tn)
		}
		var ms []Member
		for i := 0; i < 1+r.IntN(7); i++ {
			var sub []string
			for _, tn := range topics {
				if r.IntN(2) == 0 {
					sub = append(sub, tn)
				}
			}
			if len(sub) == 0 {
				sub = topics[:1]
			}
			ms = append(ms, Member{ID: fmt.Sprintf("m%d", i), Topics: sub})
		}
		// random (possibly conflicting, possibly stale) ownership claims
		for i := range ms {
			for k := 0; k < r.IntN(6); k++ {
				tn := topics[r.IntN(len(topics))]
				ms[i].Owned = append(ms[i].Owned, kt.TopicPartition{Topic: tn, Partition: int32(r.IntN(30))})
			}
		}
		plan := CooperativeSticky{}.Assign(ms, counts)
		checkPlan(t, ms, counts, plan)
		// Run again with the plan as ownership: nothing moves.
		again := CooperativeSticky{}.Assign(ownedFrom(plan, ms), counts)
		for id := range plan {
			if fmt.Sprint(plan[id]) != fmt.Sprint(again[id]) {
				t.Fatalf("iter %d: a balanced plan is not stable: %s %v -> %v", iter, id, plan[id], again[id])
			}
		}
	}
}

// A new member takes only what balance requires; nobody else loses more.
func TestCooperativeStickyMovesOnlyWhatBalanceNeeds(t *testing.T) {
	counts := map[string]int32{"orders": 12}
	ms := []Member{{ID: "a", Topics: []string{"orders"}}, {ID: "b", Topics: []string{"orders"}}}
	plan := CooperativeSticky{}.Assign(ms, counts)
	ms = append(ownedFrom(plan, ms), Member{ID: "c", Topics: []string{"orders"}})
	next := CooperativeSticky{}.Assign(ms, counts)
	checkPlan(t, ms, counts, next)
	moved := 0
	for _, m := range ms[:2] {
		keep := map[kt.TopicPartition]bool{}
		for _, tp := range next[m.ID] {
			keep[tp] = true
		}
		for _, tp := range m.Owned {
			if !keep[tp] {
				moved++
			}
		}
	}
	if moved != 4 || len(next["c"]) != 4 {
		t.Fatalf("moved %d partitions, c got %d; want 4 and 4", moved, len(next["c"]))
	}
}

// Members with different subscriptions in one group all get their topic's
// partitions (the case older assignors got wrong).
func TestCooperativeStickyDifferentSubscriptions(t *testing.T) {
	counts := map[string]int32{"a": 4, "b": 2}
	ms := []Member{{ID: "1", Topics: []string{"a"}}, {ID: "2", Topics: []string{"b"}}, {ID: "3", Topics: []string{"a"}}, {ID: "4", Topics: []string{"b"}}}
	plan := CooperativeSticky{}.Assign(ms, counts)
	checkPlan(t, ms, counts, plan)
	for id, want := range map[string]int{"1": 2, "3": 2, "2": 1, "4": 1} {
		if len(plan[id]) != want {
			t.Fatalf("member %s got %v", id, plan[id])
		}
	}
}

// The two-round protocol: a moving partition is withheld until its owner has
// revoked it, so no partition is ever owned twice, and the second round
// reaches the balanced plan.
func TestCooperativeTwoRounds(t *testing.T) {
	counts := map[string]int32{"orders": 6}
	ms := []Member{{ID: "a", Topics: []string{"orders"}}}
	plan := CooperativeSticky{}.Assign(ms, counts)
	ms = append(ownedFrom(plan, ms), Member{ID: "b", Topics: []string{"orders"}})

	round1, held := withhold(ms, CooperativeSticky{}.Assign(ms, counts))
	if held != 3 || len(round1["b"]) != 0 || len(round1["a"]) != 3 {
		t.Fatalf("round 1: held %d, plan %v", held, round1)
	}
	// a revokes what it lost and rejoins with what it kept
	ms = ownedFrom(round1, ms)
	round2, held := withhold(ms, CooperativeSticky{}.Assign(ms, counts))
	if held != 0 || len(round2["a"]) != 3 || len(round2["b"]) != 3 {
		t.Fatalf("round 2: held %d, plan %v", held, round2)
	}
	for _, tp := range round2["b"] {
		for _, o := range round1["a"] {
			if tp == o {
				t.Fatalf("%v owned by both", tp)
			}
		}
	}
}

func TestEagerOnlyForRange(t *testing.T) {
	if !IsEager(Range{}) || IsEager(CooperativeSticky{}) {
		t.Fatal("Range is eager, cooperative-sticky is not")
	}
}
