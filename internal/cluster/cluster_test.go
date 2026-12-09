package cluster

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

func fake(t *testing.T, cfg kfake.Config) *kfake.Cluster {
	t.Helper()
	f, err := kfake.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f
}

func start(t *testing.T, f *kfake.Cluster, mod func(*Options)) *Cluster {
	t.Helper()
	o := Options{Seeds: f.Addrs(), Topics: []string{"orders"}, BackoffMin: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
		Conn: conn.Options{RequestTimeout: 2 * time.Second}}
	if mod != nil {
		mod(&o)
	}
	c := New(o)
	c.Start(context.Background())
	t.Cleanup(c.Close)
	select {
	case <-c.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("bootstrap timed out")
	}
	return c
}

func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func TestBootstrapSnapshot(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 3, Topics: map[string]int32{"orders": 6}})
	c := start(t, f, nil)
	s := c.Snapshot()
	if len(s.Brokers) != 3 || s.Partitions["orders"] != 6 || len(s.Leaders) != 6 {
		t.Fatalf("snapshot %+v", s)
	}
	for p := int32(0); p < 6; p++ {
		l := s.Leaders[kt.TopicPartition{Topic: "orders", Partition: p}]
		want, _ := f.Leader("orders", p)
		if l.ID != want {
			t.Fatalf("p%d leader %d want %d", p, l.ID, want)
		}
	}
	if c.Broker(0) == nil {
		t.Fatal("broker pool not filled")
	}
}

func TestInvalidateCoalesces(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 1, Topics: map[string]int32{"orders": 1}})
	c := start(t, f, func(o *Options) { o.MinInterval = 200 * time.Millisecond })
	before := f.Requests(wire.KeyMetadata)
	for i := 0; i < 500; i++ {
		c.Invalidate()
	}
	time.Sleep(450 * time.Millisecond)
	if n := f.Requests(wire.KeyMetadata) - before; n < 1 || n > 2 {
		t.Fatalf("500 invalidations caused %d refreshes, want 1-2", n)
	}
}

func TestLeaderMoveShowsInNextSnapshot(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 3, Topics: map[string]int32{"orders": 3}})
	c := start(t, f, nil)
	f.MoveLeader("orders", 0, 2)
	c.Invalidate()
	tp := kt.TopicPartition{Topic: "orders", Partition: 0}
	waitFor(t, 3*time.Second, func() bool { return c.Snapshot().Leaders[tp].ID == 2 })
	if c.Snapshot().Leaders[tp].Epoch != 1 {
		t.Fatal("epoch must bump with a leader move")
	}
	select {
	case s := <-c.Updates():
		if s.Version < 2 {
			t.Fatal("update channel must carry the latest snapshot")
		}
	default:
		t.Fatal("no update delivered")
	}
}

func TestNeverGivesUpAndFallsBackToSeeds(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 2, Topics: map[string]int32{"orders": 2}})
	c := start(t, f, nil)
	v := c.Snapshot().Version
	f.KillBroker(0)
	f.KillBroker(1)
	c.Invalidate()
	time.Sleep(300 * time.Millisecond) // refreshes keep failing
	if err := f.RestartBroker(0); err != nil {
		t.Fatal(err)
	}
	f.RestartBroker(1)
	f.ElectLeaders()
	waitFor(t, 5*time.Second, func() bool { return c.Snapshot().Version > v && len(c.Snapshot().Brokers) == 2 })
}

func TestLeaderlessPartitionHasNoLeader(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 2, Topics: map[string]int32{"orders": 2}})
	c := start(t, f, nil)
	f.KillBroker(1)
	c.Invalidate()
	tp := kt.TopicPartition{Topic: "orders", Partition: 1} // led by broker 1
	waitFor(t, 3*time.Second, func() bool { return c.Snapshot().Leaders[tp].ID == -1 })
	if c.Broker(1) != nil {
		t.Fatal("a broker missing from the snapshot must leave the pool")
	}
}

func TestBrokerBackoffResetsAfterSuccessfulRedial(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 2, Topics: map[string]int32{"orders": 2}})
	c := start(t, f, nil)
	b := c.Broker(1)
	ctx := context.Background()
	if _, err := b.Conn(ctx); err != nil {
		t.Fatal(err)
	}
	f.KillBroker(1)
	waitFor(t, 2*time.Second, func() bool { return b.Current() == nil })
	for i := 0; i < 3; i++ {
		if _, err := b.Conn(ctx); err == nil {
			t.Fatal("dial to a dead broker must fail")
		}
	}
	if b.BackoffAttempt() == 0 {
		t.Fatal("failed dials must advance the backoff")
	}
	f.RestartBroker(1)
	waitFor(t, 3*time.Second, func() bool { _, err := b.Conn(ctx); return err == nil })
	if b.BackoffAttempt() != 0 {
		t.Fatalf("backoff attempt %d after a successful dial, want 0", b.BackoffAttempt())
	}
}

func TestResolvesHostOnEveryDial(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 1, Topics: map[string]int32{"orders": 1}, AdvertiseHost: "localhost"})
	var mu sync.Mutex
	var dialed []string
	d := &net.Dialer{}
	c := start(t, f, func(o *Options) {
		o.Conn.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
			mu.Lock()
			dialed = append(dialed, addr)
			mu.Unlock()
			return d.DialContext(ctx, network, addr)
		}
	})
	b := c.Broker(0)
	for i := 0; i < 3; i++ {
		cc, err := b.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cc.Close()
	}
	mu.Lock()
	defer mu.Unlock()
	n := 0
	for _, a := range dialed {
		if strings.HasPrefix(a, "localhost:") {
			n++
		}
	}
	if n < 3 {
		t.Fatalf("dials %v: every re-dial must pass the host name, not a cached IP", dialed)
	}
}

func TestUnsupportedVersionIsFatal(t *testing.T) {
	f := fake(t, kfake.Config{Brokers: 1, Topics: map[string]int32{"orders": 1}})
	f.SetMaxVersion(wire.KeyFetch, 10)
	c := New(Options{Seeds: f.Addrs(), Topics: []string{"orders"}, BackoffMin: 10 * time.Millisecond, BackoffMax: 20 * time.Millisecond})
	c.Start(context.Background())
	defer c.Close()
	select {
	case err := <-c.Fatal():
		if !errors.Is(err, &kt.Error{Code: int16(wire.UnsupportedVersion)}) {
			t.Fatalf("want UNSUPPORTED_VERSION, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no fatal error")
	}
}
