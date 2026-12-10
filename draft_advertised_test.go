package kago

import (
	"strings"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

// R7: bootstrap works, but the brokers advertise a host this client cannot
// resolve: the consumer says so, naming the address and advertised.listeners.
func TestAdvertisedListenerUnreachableIsReported(t *testing.T) {
	f, err := kfake.New(kfake.Config{Brokers: 1, Topics: map[string]int32{"t": 1}, AdvertiseHost: "kago-broker.invalid"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	r := start(t, fastConfig(f, "g", "t"), newCollector())
	ev := watch(r)
	eventually(t, 10*time.Second, "AdvertisedUnreachable reported", func() bool { return ev.has(AdvertisedUnreachable) })
	time.Sleep(time.Second) // retries keep failing; the report must not repeat
	ev.mu.Lock()
	defer ev.mu.Unlock()
	for _, e := range ev.es {
		if e.Kind == AdvertisedUnreachable {
			msg := e.Err.Error()
			if !strings.Contains(msg, "kago-broker.invalid") || !strings.Contains(msg, "advertised.listeners") {
				t.Fatalf("event lacks the address or the hint: %s", msg)
			}
			if n := ev.countLocked(AdvertisedUnreachable); n != 1 {
				t.Fatalf("reported %d times, want once", n)
			}
			return
		}
	}
}
