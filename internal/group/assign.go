// Package group runs the classic consumer-group protocol in one manager
// goroutine: coordinator discovery, join/sync, heartbeats, routing partitions
// to fetchers, offset loads and saves, revocation and leave.
package group

import (
	"fmt"
	"sort"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/kt"
)

// Member is one group member's subscription, as the leader sees it.
type Member struct {
	ID         string
	InstanceID string // static membership, "" if dynamic
	Topics     []string
	Owned      []kt.TopicPartition // partitions the member owns as it joins (subscription v1)
}

// validPlan checks an assignor's output: every partition it hands out exists,
// goes to a member subscribed to its topic, and appears at most once.
func validPlan(members []Member, counts map[string]int32, plan map[string][]kt.TopicPartition) error {
	subs := map[string]map[string]bool{}
	for _, m := range members {
		subs[m.ID] = map[string]bool{}
		for _, t := range m.Topics {
			subs[m.ID][t] = true
		}
	}
	seen := map[kt.TopicPartition]string{}
	for id, tps := range plan {
		if subs[id] == nil {
			return fmt.Errorf("assigned partitions to unknown member %q", id)
		}
		for _, tp := range tps {
			if n, ok := counts[tp.Topic]; !ok || tp.Partition < 0 || tp.Partition >= n {
				return fmt.Errorf("assigned unknown partition %v", tp)
			}
			if !subs[id][tp.Topic] {
				return fmt.Errorf("assigned %v to member %q, which does not subscribe to %s", tp, id, tp.Topic)
			}
			if other, dup := seen[tp]; dup {
				return fmt.Errorf("assigned %v to both %q and %q", tp, other, id)
			}
			seen[tp] = id
		}
	}
	return nil
}

// Assignor decides who gets which partitions; the group leader runs it. It is
// separate from the rebalance protocol: with any assignor but Range, the
// cooperative protocol withholds a partition that moves until its current
// owner has given it up (see withhold).
type Assignor interface {
	Name() string // protocol name sent in JoinGroup, e.g. "cooperative-sticky"
	// Assign maps each member ID to its partitions. counts holds the
	// partition count of every subscribed topic.
	Assign(members []Member, counts map[string]int32) map[string][]kt.TopicPartition
}

// Eager marks an assignor that runs under the eager protocol: every member
// gives up all its partitions before rejoining. Only Range is eager.
type Eager interface{ Eager() bool }

// IsEager reports whether a runs under the eager protocol.
func IsEager(a Assignor) bool {
	e, ok := a.(Eager)
	return ok && e.Eager()
}

// Range is Kafka's range assignor: per topic, members sorted by ID each get
// P/M contiguous partitions and the first P mod M get one more. It is the
// eager fallback.
type Range struct{}

func (Range) Name() string { return "range" }
func (Range) Eager() bool  { return true }

func (Range) Assign(members []Member, counts map[string]int32) map[string][]kt.TopicPartition {
	out := map[string][]kt.TopicPartition{}
	byTopic := map[string][]string{}
	for _, m := range members {
		if _, ok := out[m.ID]; !ok {
			out[m.ID] = []kt.TopicPartition{}
		}
		for _, t := range m.Topics {
			byTopic[t] = append(byTopic[t], m.ID)
		}
	}
	topics := make([]string, 0, len(byTopic))
	for t := range byTopic {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, topic := range topics {
		n := int(counts[topic])
		if n <= 0 {
			continue
		}
		ids := byTopic[topic]
		sort.Strings(ids)
		ids = dedupe(ids)
		per, extra := n/len(ids), n%len(ids)
		next := 0
		for i, id := range ids {
			k := per
			if i < extra {
				k++
			}
			for p := next; p < next+k; p++ {
				out[id] = append(out[id], kt.TopicPartition{Topic: topic, Partition: int32(p)})
			}
			next += k
		}
	}
	return out
}

// CooperativeSticky keeps every partition with its current owner where
// possible and moves only what balance needs. Members may subscribe to
// different topics: each partition goes only to members subscribed to its
// topic, and balance is the partition count per member among the members a
// partition could go to.
type CooperativeSticky struct{}

func (CooperativeSticky) Name() string { return "cooperative-sticky" }

func (CooperativeSticky) Assign(members []Member, counts map[string]int32) map[string][]kt.TopicPartition {
	ms := append([]Member(nil), members...)
	sort.Slice(ms, func(i, j int) bool { return ms[i].ID < ms[j].ID })
	subs := map[string]map[string]bool{}
	eligible := map[string][]string{} // topic -> subscribed member IDs, sorted
	for _, m := range ms {
		if subs[m.ID] != nil {
			continue
		}
		subs[m.ID] = map[string]bool{}
		for _, t := range m.Topics {
			if !subs[m.ID][t] {
				subs[m.ID][t] = true
				eligible[t] = append(eligible[t], m.ID)
			}
		}
	}
	owner := map[kt.TopicPartition]string{}
	have := map[string]map[kt.TopicPartition]bool{}
	for id := range subs {
		have[id] = map[kt.TopicPartition]bool{}
	}
	give := func(tp kt.TopicPartition, id string) {
		if prev, ok := owner[tp]; ok {
			delete(have[prev], tp)
		}
		owner[tp] = id
		have[id][tp] = true
	}
	// 1. Stickiness: keep valid owned partitions (first claim wins on a conflict).
	for _, m := range ms {
		for _, tp := range m.Owned {
			if n, ok := counts[tp.Topic]; !ok || tp.Partition < 0 || tp.Partition >= n || !subs[m.ID][tp.Topic] {
				continue
			}
			if _, taken := owner[tp]; !taken {
				give(tp, m.ID)
			}
		}
	}
	// 2. Unowned partitions, fewest candidates first, each to the eligible
	// member holding the fewest partitions.
	var free []kt.TopicPartition
	for t, n := range counts {
		if len(eligible[t]) == 0 {
			continue
		}
		for p := int32(0); p < n; p++ {
			if tp := (kt.TopicPartition{Topic: t, Partition: p}); owner[tp] == "" {
				free = append(free, tp)
			}
		}
	}
	sort.Slice(free, func(i, j int) bool {
		a, b := len(eligible[free[i].Topic]), len(eligible[free[j].Topic])
		if a != b {
			return a < b
		}
		return less(free[i], free[j])
	})
	least := func(ids []string, but string) string {
		best := ""
		for _, id := range ids {
			if id != but && (best == "" || len(have[id]) < len(have[best])) {
				best = id
			}
		}
		return best
	}
	for _, tp := range free {
		give(tp, least(eligible[tp.Topic], ""))
	}
	// 3. Balance: move one partition at a time from a member to an eligible
	// member holding at least two fewer, until no such move exists. Each
	// move lowers the sum of squared counts, so this ends.
	for moved := true; moved; {
		moved = false
		order := make([]string, 0, len(have))
		for id := range have {
			order = append(order, id)
		}
		sort.Slice(order, func(i, j int) bool {
			if len(have[order[i]]) != len(have[order[j]]) {
				return len(have[order[i]]) > len(have[order[j]])
			}
			return order[i] < order[j]
		})
		for _, from := range order {
			tps := sortedSet(have[from])
			for k := len(tps) - 1; k >= 0 && !moved; k-- {
				tp := tps[k]
				if to := least(eligible[tp.Topic], from); to != "" && len(have[from]) > len(have[to])+1 {
					give(tp, to)
					moved = true
				}
			}
			if moved {
				break
			}
		}
	}
	out := map[string][]kt.TopicPartition{}
	for id := range subs {
		out[id] = sortedSet(have[id])
	}
	return out
}

func sortedSet(m map[kt.TopicPartition]bool) []kt.TopicPartition {
	out := make([]kt.TopicPartition, 0, len(m))
	for tp := range m {
		out = append(out, tp)
	}
	sort.Slice(out, func(i, j int) bool { return less(out[i], out[j]) })
	return out
}

func less(a, b kt.TopicPartition) bool {
	if a.Topic != b.Topic {
		return a.Topic < b.Topic
	}
	return a.Partition < b.Partition
}

// withhold applies the cooperative protocol to a plan: a partition that a
// member other than its new owner still claims is left out of this round.
// The claimant sees it missing from its assignment, revokes it and rejoins,
// and the next round hands it over. No partition is ever owned twice.
func withhold(members []Member, plan map[string][]kt.TopicPartition) (map[string][]kt.TopicPartition, int) {
	claims := map[kt.TopicPartition][]string{}
	for _, m := range members {
		for _, tp := range m.Owned {
			claims[tp] = append(claims[tp], m.ID)
		}
	}
	out := map[string][]kt.TopicPartition{}
	held := 0
	for id, tps := range plan {
		keep := []kt.TopicPartition{}
		for _, tp := range tps {
			moving := false
			for _, c := range claims[tp] {
				if c != id {
					moving = true
				}
			}
			if moving {
				held++
				continue
			}
			keep = append(keep, tp)
		}
		out[id] = keep
	}
	return out, held
}

func dedupe(s []string) []string {
	out := s[:0]
	for i, v := range s {
		if i == 0 || v != s[i-1] {
			out = append(out, v)
		}
	}
	return out
}

// route groups owned partitions by read broker; partitions with no leader are parked.
// Today the read broker is always the leader; the name leaves room for follower fetching.
func route(owned []kt.TopicPartition, snap *cluster.Snapshot) (byBroker map[int32][]kt.TopicPartition, parked []kt.TopicPartition) {
	byBroker = map[int32][]kt.TopicPartition{}
	for _, tp := range owned {
		l, ok := snap.Leaders[tp]
		if _, known := snap.Brokers[l.ID]; !ok || l.ID < 0 || !known {
			parked = append(parked, tp)
			continue
		}
		byBroker[l.ID] = append(byBroker[l.ID], tp)
	}
	return byBroker, parked
}
