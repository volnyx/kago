package status

import (
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kt"
)

func drain(t *Tracker) []kt.Event {
	var out []kt.Event
	for {
		select {
		case e := <-t.Events():
			out = append(out, e)
		default:
			return out
		}
	}
}

func kinds(es []kt.Event) []kt.EventKind {
	var k []kt.EventKind
	for _, e := range es {
		k = append(k, e.Kind)
	}
	return k
}

var p0 = kt.TopicPartition{Topic: "t", Partition: 0}
var p1 = kt.TopicPartition{Topic: "t", Partition: 1}

func TestStateTransitions(t *testing.T) {
	tr := New(16, nil)
	if tr.Health().State != kt.Unavailable {
		t.Fatal("starts unavailable")
	}
	tr.SetCoordinator(true, nil)
	tr.SetJoined(true)
	tr.SetRouting(map[int32][]kt.TopicPartition{1: {p0}, 2: {p1}}, nil)
	if h := tr.Health(); h.State != kt.Healthy {
		t.Fatalf("healthy expected, got %v", h.State)
	}
	tr.SetBroker(1, true, nil)
	tr.SetBroker(2, false, nil)
	if h := tr.Health(); h.State != kt.Degraded || h.Brokers[2] {
		t.Fatalf("one broker down: %+v", h)
	}
	tr.SetBroker(1, false, nil)
	if tr.Health().State != kt.Unavailable {
		t.Fatal("all read brokers down must be unavailable")
	}
	tr.SetRouting(map[int32][]kt.TopicPartition{}, []kt.TopicPartition{p0, p1})
	h := tr.Health()
	if h.State != kt.Unavailable || len(h.Parked) != 2 || len(h.Brokers) != 0 {
		t.Fatalf("all parked: %+v", h)
	}
	tr.SetRouting(map[int32][]kt.TopicPartition{3: {p0, p1}}, nil)
	if tr.Health().State != kt.Healthy {
		t.Fatal("re-routed to an unknown (optimistic) broker should be healthy")
	}
	tr.SetCoordinator(false, nil)
	if tr.Health().State != kt.Degraded {
		t.Fatal("lost coordinator while fetching is degraded, not unavailable")
	}
}

func TestEventsOnTransitionsOnly(t *testing.T) {
	tr := New(16, nil)
	tr.SetCoordinator(true, nil)
	tr.SetCoordinator(true, nil)
	tr.SetBroker(1, true, nil) // unknown -> up: no event
	tr.SetBroker(1, false, nil)
	tr.SetBroker(1, false, nil)
	tr.SetBroker(1, true, nil)
	tr.SetCoordinator(false, nil)
	tr.SetCoordinator(true, nil)
	tr.SetJoined(true)
	tr.SetRouting(nil, []kt.TopicPartition{p0})
	tr.SetRouting(nil, []kt.TopicPartition{p0}) // already parked: no second event
	got := kinds(drain(tr))
	want := []kt.EventKind{kt.CoordinatorFound, kt.BrokerDown, kt.BrokerUp, kt.CoordinatorLost, kt.CoordinatorFound, kt.PartitionsParked}
	if len(got) != len(want) {
		t.Fatalf("events %v want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("events %v want %v", got, want)
		}
	}
}

func TestFullBufferNeverBlocksAndReportsDrops(t *testing.T) {
	tr := New(2, nil)
	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			tr.Emit(kt.Rebalanced, nil, nil)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("emit blocked on a full buffer")
	}
	if tr.Dropped() != 998 {
		t.Fatalf("dropped %d", tr.Dropped())
	}
	drain(tr)
	tr.Emit(kt.Rebalanced, nil, nil)
	es := drain(tr)
	if len(es) != 2 || es[0].Kind != kt.EventsDropped || es[1].Kind != kt.Rebalanced {
		t.Fatalf("after draining: %v", kinds(es))
	}
}

func TestUnavailableFor(t *testing.T) {
	now := time.Unix(0, 0)
	tr := New(4, func() time.Time { return now })
	now = now.Add(5 * time.Second)
	if d := tr.UnavailableFor(); d != 5*time.Second {
		t.Fatalf("unavailable for %v", d)
	}
	tr.SetCoordinator(true, nil)
	if tr.UnavailableFor() != 0 {
		t.Fatal("reachable coordinator ends unavailability")
	}
}

func TestBrokerUpAfterLeavingAndReturningToRouting(t *testing.T) {
	tr := New(16, nil)
	tr.SetJoined(true)
	tr.SetRouting(map[int32][]kt.TopicPartition{1: {p0}}, nil)
	tr.SetBroker(1, false, nil)
	tr.SetRouting(nil, []kt.TopicPartition{p0}) // parked: broker 1 is no longer a read broker
	tr.SetRouting(map[int32][]kt.TopicPartition{1: {p0}}, nil)
	tr.SetBroker(1, true, nil)
	es := kinds(drain(tr))
	if es[len(es)-1] != kt.BrokerUp {
		t.Fatalf("a broker reported down must be reported up when it returns: %v", es)
	}
}
