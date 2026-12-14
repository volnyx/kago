package kago

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/codectest"
	"github.com/volnyx/kago/internal/kfake"
)

// A handler stuck past RebalanceTimeout while a rebalance starts must not
// block the group: the new member gets partitions within the timeout, and
// everything is eventually handled.
func TestChaosSlowHandlerAcrossRebalance(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 4})
	produce(f, "t", 4, 20)
	col := newCollector()
	release := make(chan struct{})
	var once sync.Once
	slow := HandlerFunc(func(ctx context.Context, r Record) error {
		if r.Partition == 0 && r.Offset == 5 {
			once.Do(func() { <-release }) // ignores ctx: the worst case
		}
		return col.Handle(ctx, r)
	})
	cfgA := fastConfig(f, "g", "t")
	start(t, cfgA, slow)
	eventually(t, 10*time.Second, "A stable", func() bool { return f.Stable("g", 1) })
	time.Sleep(200 * time.Millisecond) // A is now stuck on t-0 offset 5
	joined := time.Now()
	var gotB atomic.Bool
	cfgB := fastConfig(f, "g", "t")
	cfgB.OnAssigned = func(_ context.Context, tps []TopicPartition) {
		if len(tps) > 0 {
			gotB.Store(true)
		}
	}
	start(t, cfgB, col)
	eventually(t, cfgA.RebalanceTimeout+4*time.Second, "B gets partitions despite A's stuck handler", gotB.Load)
	if d := time.Since(joined); d > cfgA.RebalanceTimeout+3*time.Second {
		t.Fatalf("rebalance took %v with RebalanceTimeout %v", d, cfgA.RebalanceTimeout)
	}
	close(release)
	eventually(t, 20*time.Second, "everything handled", func() bool { return col.count() == 80 })
	coverage(t, col, f, "t", 4)
}

// Shutting down under continuous load returns in time and never commits an
// offset past what was handled.
func TestChaosShutdownUnderLoad(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 6})
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.ShutdownTimeout = 2 * time.Second
	r := start(t, cfg, HandlerFunc(func(ctx context.Context, rec Record) error {
		time.Sleep(time.Millisecond)
		return col.Handle(ctx, rec)
	}))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			f.Produce("t", int32(i%6), kfake.Rec{Value: []byte("v")})
			time.Sleep(200 * time.Microsecond)
		}
	}()
	eventually(t, 10*time.Second, "consuming under load", func() bool { return col.count() > 500 })
	begin := time.Now()
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(begin); d > cfg.ShutdownTimeout+500*time.Millisecond {
		t.Fatalf("shutdown under load took %v", d)
	}
	close(stop)
	wg.Wait()
	for p := int32(0); p < 6; p++ {
		c := f.Committed("g", "t", p)
		for off := int64(0); off < c; off++ {
			if !col.has("t", p, off) {
				t.Fatalf("t-%d committed %d but offset %d was never handled", p, c, off)
			}
		}
	}
}

// A single record larger than MaxBatchBytes but within MaxBufferedBytes
// (uncompressed) is delivered on its own, and later records follow: no
// deadlock on the byte budget.
func TestChaosRecordLargerThanBatch(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	f.Produce("t", 0, kfake.Rec{Value: make([]byte, 3<<20)})
	produce(f, "t", 1, 10)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.MaxBufferedBytes, cfg.MaxBatchBytes = 4<<20, 1<<20
	cfg.PartitionMaxBytes = 256 << 10
	start(t, cfg, col)
	eventually(t, 15*time.Second, "big record and the rest handled", func() bool { return col.count() == 11 })
}

// Garbage on the wire (a wrong correlation ID, a truncated frame, an HTTP
// reply's 1.1 GiB "size") closes that connection and consumption recovers.
func TestChaosGarbageFramesRecover(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 3})
	produce(f, "t", 3, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "t"), col)
	eventually(t, 10*time.Second, "first batch", func() bool { return col.count() == 30 })
	for id := int32(0); id < 3; id++ {
		f.InjectGarbage(id, kfake.WrongCorrelation, kfake.TruncatedFrame, kfake.HugeSize)
	}
	produce(f, "t", 3, 10)
	eventually(t, 20*time.Second, "every broken response was served", func() bool {
		return f.PendingGarbage(0)+f.PendingGarbage(1)+f.PendingGarbage(2) == 0
	})
	produce(f, "t", 3, 10)
	eventually(t, 20*time.Second, "recovered after garbage", func() bool { return col.count() == 90 })
	select {
	case <-r.finished:
		t.Fatalf("Run returned: %v", r.err)
	default:
	}
}

// A coordinator that answers COORDINATOR_LOAD_IN_PROGRESS for seconds does
// not stop consumption and does not cause a rebalance.
func TestChaosCoordinatorLoadingForSeconds(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 3})
	produce(f, "t", 3, 10)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.SessionTimeout, cfg.RebalanceTimeout = 5*time.Second, 5*time.Second
	start(t, cfg, col)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) && col.count() == 30 })
	before := f.Rebalances("g")
	f.MoveCoordinator("g", 1, 3*time.Second)
	produce(f, "t", 3, 10)
	eventually(t, 2*time.Second, "records keep flowing while the coordinator loads", func() bool { return col.count() == 60 })
	eventually(t, 15*time.Second, "commits resume after loading", func() bool {
		for p := int32(0); p < 3; p++ {
			if f.Committed("g", "t", p) != 20 {
				return false
			}
		}
		return true
	})
	if after := f.Rebalances("g"); after != before {
		t.Fatalf("coordinator loading caused %d rebalance(s)", after-before)
	}
}

// A rebalance that starts while a worker waits out a long Backoff is not held
// up by that wait, and the failing record is still handled.
func TestChaosRebalanceDuringBackoffWait(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	produce(f, "t", 2, 5)
	col := newCollector()
	var failed atomic.Bool
	h := HandlerFunc(func(ctx context.Context, r Record) error {
		if r.Partition == 0 && r.Offset == 2 && failed.CompareAndSwap(false, true) {
			return errors.New("transient")
		}
		return col.Handle(ctx, r)
	})
	cfg := fastConfig(f, "g", "t")
	cfg.Backoff = func(int) time.Duration { return 10 * time.Second }
	start(t, cfg, h)
	eventually(t, 10*time.Second, "the first try failed", failed.Load)
	time.Sleep(100 * time.Millisecond) // now inside the 10 s backoff
	joined := time.Now()
	var gotB atomic.Bool
	cfgB := fastConfig(f, "g", "t")
	cfgB.OnAssigned = func(_ context.Context, tps []TopicPartition) {
		if len(tps) > 0 {
			gotB.Store(true)
		}
	}
	start(t, cfgB, h)
	eventually(t, 5*time.Second, "rebalance completes during the backoff", gotB.Load)
	if d := time.Since(joined); d > 3*time.Second {
		t.Fatalf("rebalance waited %v behind a 10 s backoff", d)
	}
	eventually(t, 15*time.Second, "the failed record is handled", func() bool { return col.has("t", 0, 2) })
}

// A coordinator loading for longer than SessionTimeout is not a lost
// membership: no self-fence, no rebalance.
func TestChaosCoordinatorLoadingLongerThanSession(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 3})
	produce(f, "t", 3, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "t"), col) // SessionTimeout 1.5 s
	ev := watch(r)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) && col.count() == 30 })
	before := f.Rebalances("g")
	f.MoveCoordinator("g", 1, 3*time.Second)
	time.Sleep(4 * time.Second)
	if ev.has(MembershipLost) {
		t.Fatal("self-fenced while the coordinator was only loading")
	}
	if after := f.Rebalances("g"); after != before {
		t.Fatalf("coordinator loading caused %d rebalance(s)", after-before)
	}
}

// chaosLog, when set, receives every incarnation's debug log.
var chaosLog io.Writer

type lockedFile struct {
	mu sync.Mutex
	f  *os.File
}

func (l *lockedFile) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f.Write(p)
}

var chaosDuration = flag.Duration("chaos.duration", 30*time.Second, "how long TestChaos injects faults")

// chaosLedger records every handled record and checks the invariants that
// must hold whatever the faults: order within each continuous ownership of a
// partition, and offsets committed per partition never going backwards.
type chaosLedger struct {
	mu         sync.Mutex
	handled    map[string]int                      // "topic/partition/offset" -> times handled
	last       map[string]map[TopicPartition]int64 // incarnation -> partition -> last offset in this ownership
	violations []string
}

func newLedger() *chaosLedger {
	return &chaosLedger{handled: map[string]int{}, last: map[string]map[TopicPartition]int64{}}
}

func (l *chaosLedger) violate(format string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.violations) < 20 {
		l.violations = append(l.violations, fmt.Sprintf(format, a...))
	}
}

func (l *chaosLedger) handle(inc string, r Record) {
	l.mu.Lock()
	defer l.mu.Unlock()
	tp := TopicPartition{Topic: r.Topic, Partition: r.Partition}
	m := l.last[inc]
	if m == nil {
		m = map[TopicPartition]int64{}
		l.last[inc] = m
	}
	if prev, ok := m[tp]; ok && r.Offset <= prev {
		if len(l.violations) < 20 {
			l.violations = append(l.violations, fmt.Sprintf("%s: %v offset %d handled after %d in one ownership", inc, tp, r.Offset, prev))
		}
	}
	m[tp] = r.Offset
	l.handled[fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset)]++
}

// revoked ends an ownership window: the next owner may restart lower.
func (l *chaosLedger) revoked(inc string, tps []TopicPartition) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, tp := range tps {
		delete(l.last[inc], tp)
	}
}

func (l *chaosLedger) has(topic string, p int32, off int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.handled[fmt.Sprintf("%s/%d/%d", topic, p, off)] > 0
}

func (l *chaosLedger) totals() (unique, total int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, n := range l.handled {
		unique++
		total += n
	}
	return
}

// chaosSlot is one consumer position; restarts create new incarnations.
type chaosSlot struct {
	name     string
	topic    string // two topics share one group ID
	instance string // static membership, "" = dynamic
	workers  int
	gen      int
	cur      *chaosRun
}

type chaosRun struct {
	inc      string
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
	c        *Consumer
	net      *partitioner // lets a "crash" cut the incarnation off the network
}

// TestChaos runs four consumers (two static, two dynamic; two per topic, all
// in one group, rebalancing cooperatively) against a
// three-broker fake cluster under continuous production and random faults,
// then heals everything and checks that every record was handled, order held
// within each ownership, commits never went backwards, memory stayed bounded,
// every Run shut down cleanly in time, and no goroutine leaked.
// KAGO_CHAOS_SEED replays a run; -chaos.duration sets its length.
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	seed := time.Now().UnixNano()
	if s := os.Getenv("KAGO_CHAOS_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		seed = v
	}
	t.Logf("chaos seed %d (replay with KAGO_CHAOS_SEED=%d), duration %v", seed, seed, *chaosDuration)
	rng := rand.New(rand.NewSource(seed))
	if p := os.Getenv("KAGO_CHAOS_LOG"); p != "" {
		lf, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		defer lf.Close()
		chaosLog = &lockedFile{f: lf}
	}
	defer func() { chaosLog = nil }()

	counts := map[string]int32{"a": 6, "b": 6}
	f := newFake(t, 3, map[string]int32{"a": 6, "b": 6})
	leak := goroutineCheck(t)
	ledger := newLedger()
	const group = "chaos"
	const bufCap = 256 << 10
	shutdownTimeout := 3 * time.Second

	var countsMu sync.Mutex
	partsOf := func(topic string) int32 {
		countsMu.Lock()
		defer countsMu.Unlock()
		return counts[topic]
	}

	// Producer: steady traffic to random partitions, values of 100-2000 bytes;
	// every fifth write is a compressed batch of 1-40 records, cycling through
	// all four codecs.
	var produced atomic.Int64
	prodStop := make(chan struct{})
	var bg sync.WaitGroup
	bg.Add(1)
	go func() {
		defer bg.Done()
		prng := rand.New(rand.NewSource(seed + 1))
		for i := 0; ; i++ {
			select {
			case <-prodStop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			topic := []string{"a", "b"}[prng.Intn(2)]
			p := prng.Int31n(partsOf(topic))
			if i%5 == 4 {
				// A compressed batch: highly compressible values decode to many
				// times the fetched bytes, which stresses the memory budget.
				recs := make([]kfake.Rec, 1+prng.Intn(40))
				for j := range recs {
					recs[j] = kfake.Rec{Key: []byte(strconv.Itoa(i) + "-" + strconv.Itoa(j)), Value: make([]byte, 100+prng.Intn(1900))}
				}
				id := codectest.All[(i/5)%len(codectest.All)]
				f.ProduceBatch(topic, p, kfake.BatchOpts{Codec: id, Compress: codectest.Compressor(id)}, recs...)
				produced.Add(int64(len(recs)))
				continue
			}
			f.Produce(topic, p, kfake.Rec{Key: []byte(strconv.Itoa(i)), Value: make([]byte, 100+prng.Intn(1900))})
			produced.Add(1)
		}
	}()

	// Commit sampler: committed offsets must never go backwards.
	samplerStop := make(chan struct{})
	var maxBuffered atomic.Int64
	bg.Add(1)
	go func() {
		defer bg.Done()
		seen := map[TopicPartition]int64{}
		for {
			select {
			case <-samplerStop:
				return
			case <-time.After(50 * time.Millisecond):
			}
			for _, topic := range []string{"a", "b"} {
				for p := int32(0); p < partsOf(topic); p++ {
					tp := TopicPartition{Topic: topic, Partition: p}
					c := f.Committed(group, topic, p)
					if prev, ok := seen[tp]; ok && c < prev {
						ledger.violate("committed offset of %v went back from %d to %d", tp, prev, c)
					}
					if c > seen[tp] {
						seen[tp] = c
					}
				}
			}
		}
	}()

	slots := []*chaosSlot{{name: "s0", topic: "a", instance: "s0", workers: 2}, {name: "d1", topic: "a"},
		{name: "d2", topic: "b", workers: 3}, {name: "s3", topic: "b", instance: "s3"}}
	var runsMu sync.Mutex
	startSlot := func(s *chaosSlot) {
		s.gen++
		inc := fmt.Sprintf("%s#%d", s.name, s.gen)
		cfg := fastConfig(f, group, s.topic)
		cfg.InstanceID, cfg.MaxWorkers = s.instance, s.workers
		cfg.ShutdownTimeout = shutdownTimeout
		cfg.MaxBufferedBytes, cfg.MaxBufferedPerPartition = bufCap, 32<<10
		cfg.MaxUnavailable = time.Minute
		cfg.OnRevoked = func(_ context.Context, tps []TopicPartition) { ledger.revoked(inc, tps) }
		if chaosLog != nil { // KAGO_CHAOS_LOG=file: every incarnation's debug log
			cfg.Logger = slog.New(slog.NewTextHandler(chaosLog, &slog.HandlerOptions{Level: slog.LevelDebug})).With("inc", inc)
		}
		part := newPartitioner()
		cfg.Dial = part.Dial
		hrng := rand.New(rand.NewSource(seed + int64(s.gen)*7919))
		var hmu sync.Mutex
		h := HandlerFunc(func(ctx context.Context, r Record) error {
			ledger.handle(inc, r)
			hmu.Lock()
			d := time.Duration(hrng.Intn(1500)) * time.Microsecond
			hmu.Unlock()
			time.Sleep(d)
			return nil
		})
		c, err := New(cfg, h)
		if err != nil {
			t.Fatal(err)
		}
		c.tune = fastTune()
		c.tune.shutdownTimeout = 0
		c.tune.metadataMaxAge = 5 * time.Second // added partitions are found within seconds, so the drain stays short
		ctx, cancel := context.WithCancel(context.Background())
		cr := &chaosRun{inc: inc, cancel: cancel, finished: make(chan struct{}), c: c, net: part}
		go func() { cr.err = c.Run(ctx); close(cr.finished) }()
		bg.Add(1)
		go func() { // memory bound sampler for this incarnation
			defer bg.Done()
			for {
				select {
				case <-cr.finished:
					return
				case <-time.After(20 * time.Millisecond):
				}
				if b := c.buffered(); b > maxBuffered.Load() {
					maxBuffered.Store(b)
				}
			}
		}()
		runsMu.Lock()
		s.cur = cr
		runsMu.Unlock()
	}
	stopSlot := func(s *chaosSlot) {
		runsMu.Lock()
		cr := s.cur
		runsMu.Unlock()
		begin := time.Now()
		cr.cancel()
		select {
		case <-cr.finished:
		case <-time.After(shutdownTimeout + 2*time.Second):
			ledger.violate("%s: Run did not return within ShutdownTimeout (%v)", cr.inc, shutdownTimeout)
			<-cr.finished
		}
		if cr.err != nil {
			ledger.violate("%s: Run returned %v", cr.inc, cr.err)
		}
		if d := time.Since(begin); d > shutdownTimeout+time.Second {
			ledger.violate("%s: shutdown took %v", cr.inc, d)
		}
	}
	// crashSlot emulates a process crash or a full network partition: the
	// incarnation loses every connection, cannot commit or leave, and must
	// stop processing on its own (self-fencing) before it is torn down.
	crashSlot := func(s *chaosSlot) {
		runsMu.Lock()
		cr := s.cur
		runsMu.Unlock()
		for _, a := range f.Addrs() {
			cr.net.Cut(a)
		}
		time.Sleep(1500*time.Millisecond + 500*time.Millisecond) // past SessionTimeout
		cr.cancel()
		select {
		case <-cr.finished:
		case <-time.After(shutdownTimeout + 2*time.Second):
			ledger.violate("%s: Run did not return after a crash within ShutdownTimeout", cr.inc)
			<-cr.finished
		}
	}
	for _, s := range slots {
		startSlot(s)
	}

	// Faults.
	faults := map[string]int{}
	down := int32(-1)
	coord := int32(0)
	alive := func(skip int32) []int32 {
		var out []int32
		for id := int32(0); id < 3; id++ {
			if id != skip && id != down {
				out = append(out, id)
			}
		}
		return out
	}
	end := time.Now().Add(*chaosDuration)
	for time.Now().Before(end) {
		time.Sleep(time.Duration(200+rng.Intn(1000)) * time.Millisecond)
		// Every Run must still be running: none may fail mid-chaos.
		runsMu.Lock()
		for _, s := range slots {
			select {
			case <-s.cur.finished:
				ledger.violate("%s: Run returned mid-chaos: %v", s.cur.inc, s.cur.err)
				runsMu.Unlock()
				t.Fatalf("seed %d: %v", seed, ledger.violations)
			default:
			}
		}
		runsMu.Unlock()
		switch k := rng.Intn(10); {
		case k == 0 && down < 0: // broker crash; a controller elects new leaders
			b := int32(rng.Intn(3))
			faults["kill broker"]++
			f.KillBroker(b)
			down = b
			time.Sleep(150 * time.Millisecond)
			if b == coord {
				coord = alive(-1)[rng.Intn(2)]
				f.MoveCoordinator(group, coord, time.Duration(rng.Intn(500))*time.Millisecond)
				faults["move coordinator (crash)"]++
			}
			f.ElectLeaders()
		case k == 1 && down >= 0: // the crashed broker comes back
			faults["restart broker"]++
			if err := f.RestartBroker(down); err != nil {
				t.Fatal(err)
			}
			down = -1
		case k == 2: // leader move
			topic := []string{"a", "b"}[rng.Intn(2)]
			p := rng.Int31n(partsOf(topic))
			to := alive(-1)
			faults["move leader"]++
			f.MoveLeader(topic, p, to[rng.Intn(len(to))])
		case k == 3: // coordinator move with a load period
			to := alive(coord)
			if len(to) > 0 {
				coord = to[rng.Intn(len(to))]
				faults["move coordinator"]++
				f.MoveCoordinator(group, coord, time.Duration(rng.Intn(800))*time.Millisecond)
			}
		case k == 4: // a broker stalls every response for a while
			b := alive(-1)[rng.Intn(len(alive(-1)))]
			faults["stall broker"]++
			f.Stall(b, true)
			time.Sleep(time.Duration(300+rng.Intn(900)) * time.Millisecond)
			f.Stall(b, false)
		case k == 5: // connections reset
			faults["drop connections"]++
			f.DropConnections(alive(-1)[rng.Intn(len(alive(-1)))])
		case k == 6: // broker quota throttling
			b := alive(-1)[rng.Intn(len(alive(-1)))]
			faults["throttle"]++
			f.SetThrottle(b, time.Duration(50+rng.Intn(150))*time.Millisecond)
			time.Sleep(time.Duration(300+rng.Intn(700)) * time.Millisecond)
			f.SetThrottle(b, 0)
		case k == 7 && rng.Intn(2) == 0: // one consumer restarts cleanly
			s := slots[rng.Intn(len(slots))]
			faults["restart consumer"]++
			stopSlot(s)
			startSlot(s)
		case k == 7: // one consumer crashes (no commit, no leave) and comes back
			s := slots[rng.Intn(len(slots))]
			faults["crash consumer"]++
			crashSlot(s)
			startSlot(s)
		case k == 8 && rng.Intn(3) == 0: // rolling restart of all consumers
			faults["rolling restart"]++
			for _, s := range slots {
				stopSlot(s)
				startSlot(s)
				time.Sleep(200 * time.Millisecond)
			}
		case k == 9 && rng.Intn(3) == 0: // partitions added
			topic := []string{"a", "b"}[rng.Intn(2)]
			if n := partsOf(topic); n < 10 {
				faults["add partitions"]++
				f.AddPartitions(topic, n+1)
				countsMu.Lock()
				counts[topic] = n + 1
				countsMu.Unlock()
			}
		case k == 9: // garbage on the wire
			b := alive(-1)[rng.Intn(len(alive(-1)))]
			g := []kfake.Garbage{kfake.WrongCorrelation, kfake.TruncatedFrame, kfake.HugeSize}[rng.Intn(3)]
			faults["garbage response"]++
			f.InjectGarbage(b, g)
		}
	}

	// Heal, stop producing, let the consumers drain.
	if down >= 0 {
		if err := f.RestartBroker(down); err != nil {
			t.Fatal(err)
		}
	}
	for id := int32(0); id < 3; id++ {
		f.Stall(id, false)
		f.SetThrottle(id, 0)
	}
	f.ElectLeaders()
	close(prodStop)
	healed := time.Now()
	if chaosLog != nil {
		fmt.Fprintf(chaosLog, "=== HEALED at %s\n", healed.Format(time.RFC3339Nano))
	}
	drainBy := time.Now().Add(60 * time.Second)
	for _, topic := range []string{"a", "b"} {
		for p := int32(0); p < partsOf(topic); p++ {
			hw := f.HighWatermark(topic, p)
			for off := int64(0); off < hw; off++ {
				for !ledger.has(topic, p, off) {
					if time.Now().After(drainBy) {
						t.Fatalf("seed %d: %s-%d offset %d never handled (hw %d); faults %v", seed, topic, p, off, hw, faults)
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
		}
	}
	eventually(t, 30*time.Second, "every offset committed", func() bool {
		for _, topic := range []string{"a", "b"} {
			for p := int32(0); p < partsOf(topic); p++ {
				if hw := f.HighWatermark(topic, p); hw > 0 && f.Committed(group, topic, p) != hw {
					return false
				}
			}
		}
		return true
	})
	drained := time.Since(healed)
	stopping := time.Now()
	for _, s := range slots {
		stopSlot(s)
	}
	t.Logf("drained and committed %v after healing; stopped in %v", drained.Round(time.Millisecond), time.Since(stopping).Round(time.Millisecond))
	close(samplerStop)
	bg.Wait()

	unique, total := ledger.totals()
	names := make([]string, 0, len(faults))
	for k := range faults {
		names = append(names, k)
	}
	sort.Strings(names)
	summary := ""
	for _, k := range names {
		summary += fmt.Sprintf(" %s=%d", k, faults[k])
	}
	t.Logf("chaos seed %d: produced %d, handled %d unique (%d total, %d duplicates), max buffered %d bytes (cap %d); faults:%s",
		seed, produced.Load(), unique, total, total-unique, maxBuffered.Load(), bufCap, summary)
	if int64(unique) != produced.Load() {
		t.Errorf("seed %d: handled %d unique records, produced %d", seed, unique, produced.Load())
	}
	if mb := maxBuffered.Load(); mb > bufCap+64<<10 {
		t.Errorf("seed %d: buffered %d bytes, cap %d plus one batch per fetcher", seed, mb, bufCap)
	}
	ledger.mu.Lock()
	v := append([]string(nil), ledger.violations...)
	ledger.mu.Unlock()
	// Cooperative rebalancing: no partition was ever handed to a member while
	// another still owned it.
	v = append(v, f.Violations(group)...)
	t.Logf("chaos seed %d: %d rebalances, protocol %q, cooperative violations %d", seed, f.Rebalances(group), f.Protocol(group), len(f.Violations(group)))
	if len(v) > 0 {
		t.Fatalf("seed %d: invariant violations:\n%v", seed, v)
	}
	leak()
}
