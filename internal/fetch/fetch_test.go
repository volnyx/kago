package fetch

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/wire"
)

func TestBudgetFIFOAndCap(t *testing.T) {
	b := NewBudget(100)
	ctx := context.Background()
	if n, _ := b.Acquire(ctx, 80); n != 80 {
		t.Fatal(n)
	}
	order := make(chan int, 2)
	go func() { b.Acquire(ctx, 50); order <- 1 }()
	time.Sleep(20 * time.Millisecond)
	go func() { b.Acquire(ctx, 10); order <- 2 }() // fits, but must wait behind the first waiter
	time.Sleep(20 * time.Millisecond)
	if len(order) != 0 {
		t.Fatal("a later small waiter must not jump the queue")
	}
	b.Release(30) // used 50: the first waiter (50) fits, the second (10) must keep waiting behind it
	if a := <-order; a != 1 {
		t.Fatalf("first grant went to waiter %d", a)
	}
	time.Sleep(20 * time.Millisecond)
	if len(order) != 0 {
		t.Fatal("second waiter granted over the cap")
	}
	b.Release(50)
	if a := <-order; a != 2 {
		t.Fatal("second waiter not granted")
	}
	if b.Used() != 60 {
		t.Fatalf("used %d", b.Used())
	}
	b.Release(60)
	if n, _ := b.Acquire(ctx, 1000); n != b.Cap() {
		t.Fatalf("acquire must cap at the budget size, got %d", n)
	}
}

func TestBudgetCancelRemovesWaiter(t *testing.T) {
	b := NewBudget(10)
	b.Acquire(context.Background(), 10)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := b.Acquire(ctx, 5); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	b.Release(10)
	if b.Used() != 0 {
		t.Fatalf("cancelled waiter leaked %d bytes", b.Used())
	}
}

type env struct {
	f  *kfake.Cluster
	cl *cluster.Cluster
	mb *Mailbox
	bg *Budget
}

func newEnv(t *testing.T, topics map[string]int32, brokers int) *env {
	t.Helper()
	f, err := kfake.New(kfake.Config{Brokers: brokers, Topics: topics})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	var names []string
	for n := range topics {
		names = append(names, n)
	}
	cl := cluster.New(cluster.Options{Seeds: f.Addrs(), Topics: names, BackoffMin: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
		Conn: conn.Options{RequestTimeout: 2 * time.Second}})
	cl.Start(context.Background())
	t.Cleanup(cl.Close)
	<-cl.Ready()
	return &env{f: f, cl: cl, mb: NewMailbox(), bg: NewBudget(64 << 20)}
}

func (e *env) opts() Options {
	return Options{MaxWait: 100 * time.Millisecond, MinBytes: 1, MaxBytes: 50 << 20, PartitionMaxBytes: 1 << 20,
		PerPartitionCap: 4 << 20, ResetTimestamp: wire.TimestampEarliest, Budget: e.bg, Mailbox: e.mb}
}

func (e *env) start(t *testing.T, broker int32, o Options) *Fetcher {
	f := Start(context.Background(), e.cl.Broker(broker), o)
	t.Cleanup(func() { f.Stop() })
	return f
}

func part(topic string, p int32, q *Queue) Partition {
	return Partition{TP: kt.TopicPartition{Topic: topic, Partition: p}, Offset: -1, Queue: q, Gen: 1}
}

func drainRecords(q *Queue, b *Budget) []kt.Record {
	var out []kt.Record
	for {
		bt, ok := q.Pop()
		if !ok {
			return out
		}
		b.Release(bt.Bytes)
		out = append(out, bt.Records...)
	}
}

func eventually(t *testing.T, d time.Duration, cond func() bool) {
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

func val(i int) kfake.Rec { return kfake.Rec{Value: []byte(fmt.Sprint(i))} }

func TestFetchDeliversInOrderWithGeneration(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 1)
	for i := 0; i < 10; i++ {
		e.f.Produce("t", 0, val(i))
	}
	q := NewQueue()
	f := e.start(t, 0, e.opts())
	f.Assign([]Partition{part("t", 0, q)})
	var got []kt.Record
	eventually(t, 3*time.Second, func() bool { got = append(got, drainRecords(q, e.bg)...); return len(got) == 10 })
	for i, r := range got {
		if r.Offset != int64(i) || string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("record %d: %+v", i, r)
		}
	}
	ps := f.Revoke([]kt.TopicPartition{{Topic: "t", Partition: 0}})
	if len(ps) != 1 || ps[0].Offset != 10 {
		t.Fatalf("revoke must return the position: %+v", ps)
	}
}

func TestBatchesTaggedWithGeneration(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 1)
	e.f.Produce("t", 0, val(1))
	q := NewQueue()
	f := e.start(t, 0, e.opts())
	p := part("t", 0, q)
	p.Gen = 7
	f.Assign([]Partition{p})
	eventually(t, 3*time.Second, func() bool { return q.Len() > 0 })
	b, _ := q.Pop()
	if b.Gen != 7 {
		t.Fatalf("batch gen %d", b.Gen)
	}
}

func TestFullQueueSkippedHotPartitionDoesNotStarveOthers(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 2}, 1)
	big := make([]byte, 64<<10)
	for i := 0; i < 40; i++ {
		e.f.Produce("t", 0, kfake.Rec{Value: big}) // hot partition, 2.5 MiB
	}
	o := e.opts()
	o.PerPartitionCap = 256 << 10
	o.PartitionMaxBytes = 128 << 10
	q0, q1 := NewQueue(), NewQueue()
	f := e.start(t, 0, o)
	f.Assign([]Partition{part("t", 0, q0), part("t", 1, q1)})
	eventually(t, 3*time.Second, func() bool { return q0.Bytes() >= 256<<10 })
	time.Sleep(200 * time.Millisecond)
	if q0.Bytes() > 256<<10+128<<10 {
		t.Fatalf("hot partition queue %d exceeds cap + one response", q0.Bytes())
	}
	e.f.Produce("t", 1, val(1))
	eventually(t, 2*time.Second, func() bool { return q1.Len() > 0 }) // the cold partition still gets fetched
}

func TestBufferedMemoryWithinBudget(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 4}, 2)
	e.bg = NewBudget(512 << 10)
	big := make([]byte, 32<<10)
	for p := int32(0); p < 4; p++ {
		for i := 0; i < 64; i++ {
			e.f.Produce("t", p, kfake.Rec{Value: big})
		}
	}
	o := e.opts()
	o.PartitionMaxBytes = 64 << 10
	o.PerPartitionCap = 1 << 30 // only the global budget limits
	qs := []*Queue{NewQueue(), NewQueue(), NewQueue(), NewQueue()}
	for b := int32(0); b < 2; b++ {
		f := e.start(t, b, o)
		var ps []Partition
		for p := int32(0); p < 4; p++ {
			if l, _ := e.f.Leader("t", p); l == b {
				ps = append(ps, part("t", p, qs[p]))
			}
		}
		f.Assign(ps)
	}
	time.Sleep(500 * time.Millisecond)
	var queued int64
	for _, q := range qs {
		queued += q.Bytes()
	}
	// a broker may return one batch beyond the reservation; allow one batch of slack per fetcher
	if limit := e.bg.Cap() + 2*(40<<10); queued > limit || e.bg.Used() > limit {
		t.Fatalf("queued %d, used %d, budget %d", queued, e.bg.Used(), e.bg.Cap())
	}
	if queued == 0 {
		t.Fatal("nothing fetched")
	}
	// releasing bytes lets fetching continue
	for _, q := range qs {
		drainRecords(q, e.bg)
	}
	eventually(t, 2*time.Second, func() bool {
		var n int64
		for _, q := range qs {
			n += q.Bytes()
		}
		return n > 0
	})
}

func TestThrottleHonoured(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 1)
	e.f.SetThrottle(0, 200*time.Millisecond)
	o := e.opts()
	o.MaxWait = 10 * time.Millisecond
	q := NewQueue()
	f := e.start(t, 0, o)
	f.Assign([]Partition{part("t", 0, q)})
	time.Sleep(900 * time.Millisecond)
	ts := e.f.FetchTimes(0)
	if len(ts) < 2 || len(ts) > 6 {
		t.Fatalf("%d fetches in 900ms with a 200ms throttle", len(ts))
	}
	for i := 1; i < len(ts); i++ {
		if gap := ts[i].Sub(ts[i-1]); gap < 190*time.Millisecond {
			t.Fatalf("fetch %d sent %v after the previous one, throttle is 200ms", i, gap)
		}
	}
}

func TestRotationReachesTailPartitions(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 3}, 1)
	big := make([]byte, 16<<10)
	for p := int32(0); p < 3; p++ {
		for i := 0; i < 20; i++ {
			e.f.Produce("t", p, kfake.Rec{Value: big})
		}
	}
	o := e.opts()
	o.MaxBytes = 20 << 10 // one batch per response
	qs := []*Queue{NewQueue(), NewQueue(), NewQueue()}
	f := e.start(t, 0, o)
	f.Assign([]Partition{part("t", 0, qs[0]), part("t", 1, qs[1]), part("t", 2, qs[2])})
	eventually(t, 3*time.Second, func() bool { return qs[0].Len() > 0 && qs[1].Len() > 0 && qs[2].Len() > 0 })
}

func waitReport(t *testing.T, mb *Mailbox, kind ReportKind) Report {
	t.Helper()
	deadline := time.After(5 * time.Second)
	var pending []Report
	for {
		rs := mb.Drain()
		for i, r := range rs {
			if r.Kind == kind {
				for _, p := range append(pending, rs[i+1:]...) {
					mb.Put(p)
				}
				return r
			}
			pending = append(pending, r)
		}
		select {
		case <-mb.C():
		case <-deadline:
			t.Fatalf("no report of kind %d (got %v)", kind, pending)
		}
	}
}

func TestLeaderMoveHandsBackWithPosition(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 2)
	for i := 0; i < 5; i++ {
		e.f.Produce("t", 0, val(i))
	}
	q := NewQueue()
	f := e.start(t, 0, e.opts())
	f.Assign([]Partition{part("t", 0, q)})
	eventually(t, 3*time.Second, func() bool { return len(drainRecords(q, e.bg)) > 0 || q.Len() > 0 })
	e.f.MoveLeader("t", 0, 1)
	r := waitReport(t, e.mb, HandBack)
	if len(r.Parts) != 1 || r.Parts[0].Offset != 5 || wire.CodeOf(r.Err) != wire.FencedLeaderEpoch && wire.CodeOf(r.Err) != wire.NotLeaderOrFollower {
		t.Fatalf("handback %+v err %v", r.Parts, r.Err)
	}
}

func TestBrokerKillHandsBackEverything(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 2}, 1)
	f := e.start(t, 0, e.opts())
	f.Assign([]Partition{part("t", 0, NewQueue()), part("t", 1, NewQueue())})
	waitReport(t, e.mb, BrokerUp)
	e.f.KillBroker(0)
	waitReport(t, e.mb, BrokerDown)
	r := waitReport(t, e.mb, HandBack)
	if len(r.Parts) != 2 {
		t.Fatalf("handed back %d partitions", len(r.Parts))
	}
	waitReport(t, e.mb, Exited)
	<-f.Done()
}

func TestOffsetOutOfRangeResets(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 1)
	for i := 0; i < 10; i++ {
		e.f.Produce("t", 0, val(i))
	}
	e.f.DeleteRecords("t", 0, 6)
	q := NewQueue()
	p := part("t", 0, q)
	p.Offset = 2 // deleted by retention
	f := e.start(t, 0, e.opts())
	f.Assign([]Partition{p})
	r := waitReport(t, e.mb, OffsetReset)
	if r.Parts[0].Offset != 6 {
		t.Fatalf("reset to %d, want 6", r.Parts[0].Offset)
	}
	var got []kt.Record
	eventually(t, 2*time.Second, func() bool { got = append(got, drainRecords(q, e.bg)...); return len(got) == 4 })
	if got[0].Offset != 6 {
		t.Fatal("first record after reset")
	}
}

func TestCorruptBatchIsFatal(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 1)
	e.f.Produce("t", 0, val(1))
	e.f.CorruptNext("t", 0)
	f := e.start(t, 0, e.opts())
	f.Assign([]Partition{part("t", 0, NewQueue())})
	r := waitReport(t, e.mb, FatalError)
	if !errors.Is(r.Err, &kt.Error{Code: int16(wire.CorruptMessage)}) {
		t.Fatalf("want CORRUPT_MESSAGE, got %v", r.Err)
	}
}

func TestPartialControlCompactedGzipBatches(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 1}, 1)
	e.f.ProduceBatch("t", 0, kfake.BatchOpts{Gzip: true}, val(0), val(1))                                      // 0,1
	e.f.ProduceBatch("t", 0, kfake.BatchOpts{OffsetDeltas: []int32{0, 3}, LastOffsetDelta: 4}, val(2), val(5)) // 2,5 (span 2-6)
	e.f.ProduceBatch("t", 0, kfake.BatchOpts{Control: true}, kfake.Rec{Key: []byte{0, 0, 0, 1}})               // 7
	e.f.Produce("t", 0, val(8))                                                                                // 8
	e.f.PartialTrailing("t", 0, true)
	q := NewQueue()
	f := e.start(t, 0, e.opts())
	f.Assign([]Partition{part("t", 0, q)})
	var got []int64
	eventually(t, 3*time.Second, func() bool {
		for _, r := range drainRecords(q, e.bg) {
			got = append(got, r.Offset)
		}
		return len(got) >= 5
	})
	want := []int64{0, 1, 2, 5, 8}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("offsets %v want %v", got, want)
	}
	ps := f.Revoke([]kt.TopicPartition{{Topic: "t", Partition: 0}})
	if ps[0].Offset != 9 {
		t.Fatalf("position %d want 9", ps[0].Offset)
	}
}

func TestStopReturnsPartitions(t *testing.T) {
	e := newEnv(t, map[string]int32{"t": 2}, 1)
	f := Start(context.Background(), e.cl.Broker(0), e.opts())
	f.Assign([]Partition{part("t", 0, NewQueue()), part("t", 1, NewQueue())})
	if ps := f.Stop(); len(ps) != 2 {
		t.Fatalf("stop returned %d", len(ps))
	}
	if f.Assign(nil) {
		t.Fatal("assign after stop must report false")
	}
}

// A worker may pop a batch and release its bytes while process is still
// pushing the rest of the response. Compressed batches decode to far more than
// the reservation, so process must count the excess before it pushes, or the
// early releases clamp at zero and the later Force leaks bytes until Acquire
// blocks for good (found with gzip and 48 partitions on a real broker).
func TestEagerWorkerReleaseDoesNotLeakBudget(t *testing.T) {
	const parts, batches, perBatch = 8, 100, 20
	e := newEnv(t, map[string]int32{"t": parts}, 1)
	e.bg = NewBudget(1 << 20)
	v := make([]byte, 4<<10) // zeros: gzip shrinks each batch to a few hundred bytes
	for p := int32(0); p < parts; p++ {
		for b := 0; b < batches; b++ {
			recs := make([]kfake.Rec, perBatch)
			for i := range recs {
				recs[i] = kfake.Rec{Value: v}
			}
			e.f.ProduceBatch("t", p, kfake.BatchOpts{Gzip: true}, recs...)
		}
	}
	o := e.opts()
	o.PartitionMaxBytes = 32 << 10
	o.PerPartitionCap = 1 << 30
	o.MaxBatchBytes = 64 << 10 // several fetches per partition
	var got atomic.Int64
	var ps []Partition
	for p := int32(0); p < parts; p++ {
		q := NewQueue()
		q.SetNotify(func() { // an instant worker: drain and release inside Push
			for {
				bt, ok := q.Pop()
				if !ok {
					return
				}
				e.bg.Release(bt.Bytes)
				got.Add(int64(len(bt.Records)))
			}
		})
		ps = append(ps, part("t", p, q))
	}
	e.start(t, 0, o).Assign(ps)
	want := int64(parts * batches * perBatch)
	deadline := time.Now().Add(10 * time.Second)
	for got.Load() < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := got.Load(); n < want {
		t.Fatalf("fetching stalled at %d of %d records; budget used %d of %d with nothing queued", n, want, e.bg.Used(), e.bg.Cap())
	}
	// Caught up and idle, the fetcher holds at most one reservation.
	idle := int64(parts) * int64(o.PartitionMaxBytes)
	eventually(t, 2*time.Second, func() bool { return e.bg.Used() <= idle })
}

func TestBudgetTryAcquire(t *testing.T) {
	b := NewBudget(100)
	if got := b.TryAcquire(30); got != 30 || b.Used() != 30 {
		t.Fatalf("got %d, used %d", got, b.Used())
	}
	if got := b.TryAcquire(200); got != 70 || b.Used() != 100 {
		t.Fatalf("partial: got %d, used %d", got, b.Used())
	}
	if got := b.TryAcquire(1); got != 0 {
		t.Fatalf("full budget gave %d", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.Acquire(ctx, 50) // a waiter
	eventually(t, time.Second, func() bool { b.mu.Lock(); defer b.mu.Unlock(); return b.waiters.Len() == 1 })
	b.Release(60)
	// the waiter took 50 of the 60 freed; TryAcquire may take the rest
	if got := b.TryAcquire(100); got != 10 {
		t.Fatalf("after waiter: got %d, used %d", got, b.Used())
	}
}

// Compressed batches decode to many times their wire size, so the budget must
// bound decoded bytes: the reservation is topped up only from free budget and
// decoding stops at a record boundary when it runs out.
func TestCompressedBufferedMemoryWithinBudget(t *testing.T) {
	const parts = 4
	e := newEnv(t, map[string]int32{"t": parts}, 1)
	e.bg = NewBudget(512 << 10)
	v := make([]byte, 2<<10) // zeros: about 1000:1 in gzip
	for p := int32(0); p < parts; p++ {
		for b := 0; b < 200; b++ {
			recs := make([]kfake.Rec, 10)
			for i := range recs {
				recs[i] = kfake.Rec{Value: v}
			}
			e.f.ProduceBatch("t", p, kfake.BatchOpts{Gzip: true}, recs...)
		}
	}
	o := e.opts()
	o.PartitionMaxBytes = 64 << 10
	o.PerPartitionCap = 1 << 30 // only the global budget limits
	qs := make([]*Queue, parts)
	var ps []Partition
	for p := range qs {
		qs[p] = NewQueue()
		ps = append(ps, part("t", int32(p), qs[p]))
	}
	e.start(t, 0, o).Assign(ps)
	time.Sleep(500 * time.Millisecond)
	var queued int64
	for _, q := range qs {
		queued += q.Bytes()
	}
	// slack: one record per partition beyond the cap
	if limit := e.bg.Cap() + parts*int64(len(v)+64); queued > limit || e.bg.Used() > limit {
		t.Fatalf("queued %d, used %d, budget %d", queued, e.bg.Used(), e.bg.Cap())
	}
	if queued == 0 {
		t.Fatal("nothing fetched")
	}
	var n int
	for _, q := range qs {
		n += len(drainRecords(q, e.bg))
	}
	eventually(t, 2*time.Second, func() bool { // releasing lets fetching continue
		var m int64
		for _, q := range qs {
			m += q.Bytes()
		}
		return m > 0
	})
}

// Partitions of one response decode in parallel: each partition's records
// still arrive complete and in offset order, the decoded bytes stay within the
// budget (plus one record per partition), and nothing leaks.
func TestParallelDecodeKeepsOrderAndBudget(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("parallel decode needs GOMAXPROCS >= 2")
	}
	const parts, batches, perBatch = 16, 40, 25
	e := newEnv(t, map[string]int32{"t": parts}, 1)
	e.bg = NewBudget(256 << 10)
	v := make([]byte, 1<<10)
	for p := int32(0); p < parts; p++ {
		for b := 0; b < batches; b++ {
			recs := make([]kfake.Rec, perBatch)
			for i := range recs {
				recs[i] = kfake.Rec{Value: v}
			}
			e.f.ProduceBatch("t", p, kfake.BatchOpts{Gzip: b%2 == 0}, recs...) // gzip and plain mixed
		}
	}
	o := e.opts()
	o.PartitionMaxBytes = 64 << 10
	o.PerPartitionCap = 1 << 30 // only the global budget limits
	var got, peak atomic.Int64
	var bad atomic.Value
	var ps []Partition
	for p := int32(0); p < parts; p++ {
		q := NewQueue()
		var next int64 // only this queue's notify touches it, one batch at a time
		var mu sync.Mutex
		q.SetNotify(func() {
			mu.Lock()
			defer mu.Unlock()
			if u := e.bg.Used(); u > peak.Load() {
				peak.Store(u)
			}
			for {
				bt, ok := q.Pop()
				if !ok {
					return
				}
				for _, r := range bt.Records {
					if r.Offset != next {
						bad.Store(fmt.Sprintf("partition %d: offset %d, want %d", r.Partition, r.Offset, next))
					}
					next = r.Offset + 1
				}
				got.Add(int64(len(bt.Records)))
				e.bg.Release(bt.Bytes)
			}
		})
		ps = append(ps, part("t", p, q))
	}
	e.start(t, 0, o).Assign(ps)
	want := int64(parts * batches * perBatch)
	deadline := time.Now().Add(10 * time.Second)
	for got.Load() < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if msg := bad.Load(); msg != nil {
		t.Fatal(msg)
	}
	if n := got.Load(); n != want {
		t.Fatalf("delivered %d of %d records", n, want)
	}
	if limit := e.bg.Cap() + parts*int64(len(v)+64); peak.Load() > limit {
		t.Fatalf("budget peaked at %d, limit %d", peak.Load(), limit)
	}
	idle := int64(parts) * int64(o.PartitionMaxBytes)
	eventually(t, 2*time.Second, func() bool { return e.bg.Used() <= idle })
}
