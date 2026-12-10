// Package status tracks the consumer's health and emits events. Events go to
// a buffered channel that is never blocked on: when it is full, events are
// dropped and counted, and an EventsDropped event reports the count later.
package status

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/volnyx/kago/internal/kt"
)

// DefaultBuffer is the Events() channel capacity.
const DefaultBuffer = 256

// Tracker holds the health inputs and derives the overall state.
type Tracker struct {
	mu      sync.Mutex
	events  chan kt.Event
	dropped int
	now     func() time.Time

	coordinator bool
	joined      bool
	brokers     map[int32]bool              // read brokers: reachable (missing = not yet known)
	reported    map[int32]bool              // brokers reported down and not yet reported up
	routing     map[kt.TopicPartition]int32 // owned partition -> read broker (-1 = parked)

	missing []string // subscribed topics that do not exist

	state kt.State
	since time.Time

	log *slog.Logger // transitions are logged once each; nil = silent
}

// SetLogger makes the tracker log every transition once: broker down/up,
// coordinator lost/found and state changes. Retry loops log at debug level,
// so an outage produces a handful of lines instead of one per retry.
func (t *Tracker) SetLogger(l *slog.Logger) {
	t.mu.Lock()
	t.log = l
	t.mu.Unlock()
}

func (t *Tracker) logf(level slog.Level, msg string, args ...any) {
	if t.log != nil {
		t.log.Log(context.Background(), level, msg, args...)
	}
}

// SetMissingTopics records subscribed topics that do not exist. A newly
// missing topic emits TopicMissing; missing topics make the state Degraded,
// never Unavailable, since the rest of the subscription keeps flowing.
func (t *Tracker) SetMissingTopics(topics []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	was := map[string]bool{}
	for _, m := range t.missing {
		was[m] = true
	}
	var fresh []string
	for _, m := range topics {
		if !was[m] {
			fresh = append(fresh, m)
		}
	}
	t.missing = append([]string(nil), topics...)
	sort.Strings(t.missing)
	if len(fresh) > 0 {
		sort.Strings(fresh)
		t.emitLocked(kt.Event{Kind: kt.TopicMissing, Broker: -1, Err: fmt.Errorf("kago: subscribed topic(s) %v do not exist; waiting for them to be created", fresh)})
	}
	t.recomputeLocked()
}

// New returns a tracker. It starts Unavailable: nothing is reachable yet.
func New(buffer int, now func() time.Time) *Tracker {
	if buffer <= 0 {
		buffer = DefaultBuffer
	}
	if now == nil {
		now = time.Now
	}
	return &Tracker{
		events:   make(chan kt.Event, buffer),
		now:      now,
		brokers:  map[int32]bool{},
		reported: map[int32]bool{},
		routing:  map[kt.TopicPartition]int32{},
		state:    kt.Unavailable,
		since:    now(),
	}
}

// Events is the lossy event stream.
func (t *Tracker) Events() <-chan kt.Event { return t.events }

// Emit sends an event without blocking.
func (t *Tracker) Emit(kind kt.EventKind, parts []kt.TopicPartition, err error) {
	t.mu.Lock()
	t.emitLocked(kt.Event{Kind: kind, Broker: -1, Partitions: parts, Err: err})
	t.mu.Unlock()
}

func (t *Tracker) emitLocked(e kt.Event) {
	e.Time = t.now()
	if t.dropped > 0 {
		select {
		case t.events <- kt.Event{Kind: kt.EventsDropped, Time: e.Time, Broker: -1, Err: fmt.Errorf("kago: %d events dropped", t.dropped)}:
			t.dropped = 0
		default:
		}
	}
	select {
	case t.events <- e:
	default:
		t.dropped++
	}
}

// Dropped returns how many events are waiting to be reported as dropped.
func (t *Tracker) Dropped() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.dropped
}

// SetCoordinator records whether the group coordinator is reachable.
func (t *Tracker) SetCoordinator(ok bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if ok != t.coordinator {
		t.coordinator = ok
		if ok {
			t.emitLocked(kt.Event{Kind: kt.CoordinatorFound, Broker: -1})
			t.logf(slog.LevelInfo, "kago: group coordinator reachable")
		} else {
			t.emitLocked(kt.Event{Kind: kt.CoordinatorLost, Broker: -1, Err: err})
			t.logf(slog.LevelWarn, "kago: group coordinator lost", "err", err)
		}
	}
	t.recomputeLocked()
}

// SetJoined records whether the member holds a current assignment.
func (t *Tracker) SetJoined(ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.joined = ok
	t.recomputeLocked()
}

// SetBroker records whether a read broker is reachable.
func (t *Tracker) SetBroker(id int32, ok bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.brokers[id] = ok
	switch {
	case !ok && !t.reported[id]:
		t.reported[id] = true
		t.emitLocked(kt.Event{Kind: kt.BrokerDown, Broker: id, Err: err})
		t.logf(slog.LevelWarn, "kago: broker down", "broker", id, "err", err)
	case ok && t.reported[id]:
		delete(t.reported, id)
		t.emitLocked(kt.Event{Kind: kt.BrokerUp, Broker: id})
		t.logf(slog.LevelInfo, "kago: broker back", "broker", id)
	}
	t.recomputeLocked()
}

// SetRouting records which read broker serves each owned partition. Brokers
// that are no longer read brokers drop out of Health.Brokers; partitions that
// become parked are reported with a PartitionsParked event.
func (t *Tracker) SetRouting(byBroker map[int32][]kt.TopicPartition, parked []kt.TopicPartition) {
	t.mu.Lock()
	defer t.mu.Unlock()
	next := map[kt.TopicPartition]int32{}
	for id, tps := range byBroker {
		for _, tp := range tps {
			next[tp] = id
		}
	}
	var newlyParked []kt.TopicPartition
	for _, tp := range parked {
		if prev, ok := t.routing[tp]; !ok || prev >= 0 {
			newlyParked = append(newlyParked, tp)
		}
		next[tp] = -1
	}
	t.routing = next
	for id := range t.brokers {
		if _, ok := byBroker[id]; !ok {
			delete(t.brokers, id)
		}
	}
	if len(newlyParked) > 0 {
		sortTPs(newlyParked)
		t.emitLocked(kt.Event{Kind: kt.PartitionsParked, Broker: -1, Partitions: newlyParked})
	}
	t.recomputeLocked()
}

func (t *Tracker) recomputeLocked() {
	s := kt.Healthy
	if !t.coordinator || len(t.parkedLocked()) > 0 || len(t.missing) > 0 {
		s = kt.Degraded
	}
	for _, ok := range t.brokers {
		if !ok {
			s = kt.Degraded
		}
	}
	if t.unavailableLocked() {
		s = kt.Unavailable
	}
	if s != t.state {
		level := slog.LevelWarn
		if s == kt.Healthy {
			level = slog.LevelInfo
		}
		t.logf(level, "kago: consumer state changed", "from", t.state.String(), "to", s.String())
		t.state = s
		t.since = t.now()
	}
}

// unavailableLocked: nothing can be fetched. Either there is no assignment and
// no coordinator to get one from, or every owned partition is parked or on an
// unreachable broker.
func (t *Tracker) unavailableLocked() bool {
	if !t.joined {
		return !t.coordinator
	}
	if len(t.routing) == 0 {
		return false
	}
	for _, b := range t.routing {
		if b < 0 {
			continue
		}
		if ok, known := t.brokers[b]; !known || ok {
			return false
		}
	}
	return true
}

func (t *Tracker) parkedLocked() []kt.TopicPartition {
	var out []kt.TopicPartition
	for tp, b := range t.routing {
		if b < 0 {
			out = append(out, tp)
		}
	}
	sortTPs(out)
	return out
}

// Health returns a snapshot.
func (t *Tracker) Health() kt.Health {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := kt.Health{State: t.state, Since: t.since, Coordinator: t.coordinator, Brokers: map[int32]bool{}, Parked: t.parkedLocked(),
		Missing: len(t.missing) > 0}
	for id, ok := range t.brokers {
		h.Brokers[id] = ok
	}
	return h
}

// UnavailableFor returns how long the state has been Unavailable (0 if not).
func (t *Tracker) UnavailableFor() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != kt.Unavailable {
		return 0
	}
	return t.now().Sub(t.since)
}

func sortTPs(tps []kt.TopicPartition) {
	sort.Slice(tps, func(i, j int) bool {
		if tps[i].Topic != tps[j].Topic {
			return tps[i].Topic < tps[j].Topic
		}
		return tps[i].Partition < tps[j].Partition
	})
}
