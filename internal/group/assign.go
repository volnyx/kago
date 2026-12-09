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

// Assignor decides which member gets which partitions. It is separate from the
// rebalance protocol, which decides how partitions change hands.
type Assignor interface {
	Name() string
	Assign(members []Member, partitions map[string]int32) map[string]map[string][]int32
}

// Range is Kafka's range assignor: per topic, members sorted by ID each get
// P/M contiguous partitions and the first P mod M get one more.
type Range struct{}

func (Range) Name() string { return "range" }

func (Range) Assign(members []Member, partitions map[string]int32) map[string]map[string][]int32 {
	out := map[string]map[string][]int32{}
	byTopic := map[string][]string{}
	for _, m := range members {
		out[m.ID] = map[string][]int32{}
		for _, t := range m.Topics {
			byTopic[t] = append(byTopic[t], m.ID)
		}
	}
	for topic, ids := range byTopic {
		n := partitions[topic]
		if n <= 0 {
			continue
		}
		sort.Strings(ids)
		ids = dedupe(ids)
		per, extra := int(n)/len(ids), int(n)%len(ids)
		next := int32(0)
		for i, id := range ids {
			k := per
			if i < extra {
				k++
			}
			for j := 0; j < k; j++ {
				out[id][topic] = append(out[id][topic], next)
				next++
			}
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
