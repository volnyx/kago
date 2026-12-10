package kago

import (
	"testing"
	"time"
)

// R6: a topic that does not exist yet is reported, not fatal and not an
// outage; consumption starts once it is created. A consumer of another topic
// sharing the group ID is unaffected.
func TestTopicCreatedAfterStart(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 2})
	produce(f, "t", 2, 5)
	col := newCollector()
	other := start(t, fastConfig(f, "g", "t"), col)
	cfg := fastConfig(f, "g", "late")
	cfg.MaxUnavailable = 2 * time.Second
	r := start(t, cfg, col)
	ev := watch(r)
	eventually(t, 10*time.Second, "existing topic consumed", func() bool { return col.count() == 10 })
	eventually(t, 5*time.Second, "TopicMissing reported", func() bool { return ev.has(TopicMissing) && r.c.Health().Missing })
	time.Sleep(3 * time.Second) // longer than MaxUnavailable: must not be an outage
	for _, x := range []*running{r, other} {
		select {
		case <-x.finished:
			t.Fatalf("Run returned while a topic was missing: %v", x.err)
		default:
		}
	}
	if s := r.c.Health().State; s == Unavailable {
		t.Fatalf("missing topic reported as %v", s)
	}
	f.AddPartitions("late", 2)
	produce(f, "late", 2, 5)
	eventually(t, 15*time.Second, "new topic consumed", func() bool { return col.count() == 20 })
	coverage(t, col, f, "late", 2)
	eventually(t, 5*time.Second, "Missing cleared", func() bool { return !r.c.Health().Missing })
}

// R6: deleting a topic drops its partitions; it is not an outage, and the
// other topic's consumer in the same group keeps flowing.
func TestTopicDeletedMidStream(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"a": 2, "b": 2})
	produce(f, "a", 2, 5)
	produce(f, "b", 2, 5)
	col := newCollector()
	cfgA := fastConfig(f, "g", "a")
	cfgA.MaxUnavailable = 2 * time.Second
	cfgB := cfgA
	cfgB.Topic = "b"
	ra := start(t, cfgA, col)
	rb := start(t, cfgB, col)
	eventually(t, 10*time.Second, "both topics consumed", func() bool { return col.count() == 20 })
	f.DeleteTopic("b")
	produce(f, "a", 2, 5)
	eventually(t, 10*time.Second, "remaining topic keeps flowing", func() bool { return col.count() == 30 })
	time.Sleep(3 * time.Second)
	for _, x := range []*running{ra, rb} {
		select {
		case <-x.finished:
			t.Fatalf("Run returned after a topic was deleted: %v", x.err)
		default:
		}
	}
	if s := rb.c.Health().State; s == Unavailable {
		t.Fatalf("deleted topic reported as %v", s)
	}
	produce(f, "a", 2, 5)
	eventually(t, 10*time.Second, "still flowing", func() bool { return col.count() == 40 })
}
