package kago

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

// partitioner is a Config.Dial that can cut one client off from chosen broker
// addresses: open connections are closed and new dials are refused, as a
// network partition between this client and those brokers would.
type partitioner struct {
	mu    sync.Mutex
	cut   map[string]bool
	conns map[string][]net.Conn
	d     net.Dialer
}

func newPartitioner() *partitioner {
	return &partitioner{cut: map[string]bool{}, conns: map[string][]net.Conn{}}
}

func (p *partitioner) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	p.mu.Lock()
	if p.cut[addr] {
		p.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
	}
	p.mu.Unlock()
	c, err := p.d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut[addr] {
		c.Close()
		return nil, errors.New("partitioned")
	}
	p.conns[addr] = append(p.conns[addr], c)
	return c, nil
}

// Cut partitions the client from addr; Heal undoes it.
func (p *partitioner) Cut(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut[addr] = true
	for _, c := range p.conns[addr] {
		c.Close()
	}
	p.conns[addr] = nil
}

func (p *partitioner) Heal(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.cut, addr)
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func newFake(t *testing.T, brokers int, topics map[string]int32) *kfake.Cluster {
	t.Helper()
	f, err := kfake.New(kfake.Config{Brokers: brokers, Topics: topics})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f
}

// fastConfig shortens every timer so failure scenarios run in seconds.
func fastConfig(f *kfake.Cluster, group, topic string) Config {
	return Config{
		Brokers: f.Addrs(), GroupID: group, Topic: topic,
		SessionTimeout: 1500 * time.Millisecond, HeartbeatInterval: 100 * time.Millisecond, RebalanceTimeout: 3 * time.Second,
		CommitInterval: 100 * time.Millisecond, MaxUnavailable: 20 * time.Second, FetchMaxWait: 50 * time.Millisecond,
		Logger: quiet,
	}
}

func fastTune() tuning {
	return tuning{backoffMin: 10 * time.Millisecond, backoffMax: 100 * time.Millisecond, livenessCheck: 25 * time.Millisecond,
		shutdownTimeout: 3 * time.Second, requestTimeout: 2 * time.Second, metadataMaxAge: time.Minute}
}

type running struct {
	c        *Consumer
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
}

func start(t *testing.T, cfg Config, h Handler, mw ...Middleware) *running {
	t.Helper()
	return startTuned(t, cfg, fastTune(), h, mw...)
}

func startTuned(t *testing.T, cfg Config, tune tuning, h Handler, mw ...Middleware) *running {
	t.Helper()
	c, err := New(cfg, h, mw...)
	if err != nil {
		t.Fatal(err)
	}
	c.tune = tune
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{c: c, cancel: cancel, finished: make(chan struct{})}
	go func() { r.err = c.Run(ctx); close(r.finished) }()
	t.Cleanup(func() { r.stop(t) })
	return r
}

// stop cancels Run and returns its result.
func (r *running) stop(t *testing.T) error {
	r.cancel()
	return r.wait(t, 15*time.Second)
}

// wait waits for Run to return on its own.
func (r *running) wait(t *testing.T, d time.Duration) error {
	t.Helper()
	select {
	case <-r.finished:
		return r.err
	case <-time.After(d):
		t.Fatal("Run did not return in time")
		return nil
	}
}

// collector records every handled record.
type collector struct {
	mu   sync.Mutex
	seen map[int32][]int64
	all  map[string]int // "p/offset" -> times handled
	hook func(ctx context.Context, r Record) error
}

func newCollector() *collector { return &collector{seen: map[int32][]int64{}, all: map[string]int{}} }

func (c *collector) Handle(ctx context.Context, r Record) error {
	if c.hook != nil {
		if err := c.hook(ctx, r); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen[r.Partition] = append(c.seen[r.Partition], r.Offset)
	c.all[fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset)]++
	return nil
}

func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.all)
}

func (c *collector) has(topic string, p int32, off int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.all[fmt.Sprintf("%s/%d/%d", topic, p, off)] > 0
}

// inOrder checks that each partition's first deliveries are strictly increasing.
func (c *collector) inOrder(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for p, offs := range c.seen {
		for i := 1; i < len(offs); i++ {
			if offs[i] <= offs[i-1] {
				t.Fatalf("partition %d: offset %d after %d", p, offs[i], offs[i-1])
			}
		}
	}
}

func produce(f *kfake.Cluster, topic string, parts int32, perPart int) int {
	n := 0
	for p := int32(0); p < parts; p++ {
		for i := 0; i < perPart; i++ {
			f.Produce(topic, p, kfake.Rec{Key: []byte(fmt.Sprint(p)), Value: []byte(fmt.Sprintf("%d-%d", p, i))})
			n++
		}
	}
	return n
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// coverage asserts every produced offset of topic was handled at least once.
func coverage(t *testing.T, c *collector, f *kfake.Cluster, topic string, parts int32) {
	t.Helper()
	for p := int32(0); p < parts; p++ {
		hw := f.HighWatermark(topic, p)
		for off := int64(0); off < hw; off++ {
			if !c.has(topic, p, off) {
				t.Fatalf("%s-%d offset %d never handled (hw %d)", topic, p, off, hw)
			}
		}
	}
}

// eventLog drains a consumer's events in the background.
type eventLog struct {
	mu sync.Mutex
	es []Event
}

func watch(r *running) *eventLog {
	l := &eventLog{}
	go func() {
		for e := range r.c.Events() {
			l.mu.Lock()
			l.es = append(l.es, e)
			l.mu.Unlock()
		}
	}()
	return l
}

func (l *eventLog) has(k EventKind) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.es {
		if e.Kind == k {
			return true
		}
	}
	return false
}

func (l *eventLog) count(k EventKind) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, e := range l.es {
		if e.Kind == k {
			n++
		}
	}
	return n
}

// goroutineCheck fails if goroutines started during the test are still alive.
func goroutineCheck(t *testing.T) func() {
	before := runtime.NumGoroutine()
	return func() {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if runtime.NumGoroutine() <= before {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		var kago []string
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			if strings.Contains(g, "volnyx/kago") && !strings.Contains(g, "kfake") && !strings.Contains(g, "_test.go") {
				kago = append(kago, g)
			}
		}
		sort.Strings(kago)
		if len(kago) > 0 {
			t.Fatalf("leaked %d goroutines (%d -> %d):\n%s", len(kago), before, runtime.NumGoroutine(), strings.Join(kago, "\n\n"))
		}
	}
}

func (l *eventLog) countLocked(k EventKind) int {
	n := 0
	for _, e := range l.es {
		if e.Kind == k {
			n++
		}
	}
	return n
}

// ownedSet follows OnAssigned and OnRevoked, which under cooperative
// rebalancing report only the partitions that change hands.
type ownedSet struct {
	mu  sync.Mutex
	set map[TopicPartition]bool
}

func trackOwned(cfg *Config) *ownedSet {
	o := &ownedSet{set: map[TopicPartition]bool{}}
	prevA, prevR := cfg.OnAssigned, cfg.OnRevoked
	cfg.OnAssigned = func(ctx context.Context, tps []TopicPartition) {
		o.mu.Lock()
		for _, tp := range tps {
			o.set[tp] = true
		}
		o.mu.Unlock()
		if prevA != nil {
			prevA(ctx, tps)
		}
	}
	cfg.OnRevoked = func(ctx context.Context, tps []TopicPartition) {
		o.mu.Lock()
		for _, tp := range tps {
			delete(o.set, tp)
		}
		o.mu.Unlock()
		if prevR != nil {
			prevR(ctx, tps)
		}
	}
	return o
}

func (o *ownedSet) n() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.set)
}
