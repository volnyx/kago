// Package group runs the classic consumer-group protocol in one manager
// goroutine: coordinator discovery, join/sync, heartbeats, routing partitions
// to fetchers, offset loads and saves, revocation and leave.
package group

import (
	"sort"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/kt"
)

// Member is one group member's subscription, as the leader sees it.
type Member struct {
	ID     string
	Topics []string
}

// Assignor decides who gets which partitions; the group leader runs it. It is
// separate from the rebalance protocol (membership), which decides how
// partitions change hands.
type Assignor interface {
	Name() string // protocol name sent in JoinGroup, e.g. "range"
	// Assign maps each member ID to its partitions. partitions holds every
	// known partition ID per topic.
	Assign(members []Member, partitions map[string][]int32) map[string][]kt.TopicPartition
}

// Range is Kafka's range assignor: per topic, members sorted by ID each get
// P/M contiguous partitions and the first P mod M get one more.
type Range struct{}

func (Range) Name() string { return "range" }

func (Range) Assign(members []Member, partitions map[string][]int32) map[string][]kt.TopicPartition {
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
		ids := byTopic[topic]
		ps := append([]int32(nil), partitions[topic]...)
		if len(ps) == 0 {
			continue
		}
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
		sort.Strings(ids)
		ids = dedupe(ids)
		per, extra := len(ps)/len(ids), len(ps)%len(ids)
		next := 0
		for i, id := range ids {
			k := per
			if i < extra {
				k++
			}
			for _, p := range ps[next : next+k] {
				out[id] = append(out[id], kt.TopicPartition{Topic: topic, Partition: p})
			}
			next += k
		}
	}
	return out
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
