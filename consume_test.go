package kago

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

// A single record larger than MaxBufferedBytes, compressed or not, is the
// only decoding error: Run stops with an error that names the setting.
func TestRecordLargerThanBufferIsFatalAndNamed(t *testing.T) {
	for _, gz := range []bool{true, false} {
		f := newFake(t, 1, map[string]int32{"t": 1})
		f.ProduceBatch("t", 0, kfake.BatchOpts{Gzip: gz}, kfake.Rec{Value: make([]byte, 8<<20)})
		cfg := fastConfig(f, "g", "t")
		cfg.MaxBufferedBytes = 1 << 20
		r := start(t, cfg, newCollector())
		err := r.wait(t, 15*time.Second)
		if err == nil || !strings.Contains(err.Error(), "MaxBufferedBytes") || !strings.Contains(err.Error(), "single record") {
			t.Fatalf("gzip=%v: want an error naming MaxBufferedBytes, got %v", gz, err)
		}
	}
}

// A compressed batch far larger than MaxBatchBytes is not an error: it is
// delivered in pieces through refetches, every record exactly once, in order.
func TestOversizedBatchDeliveredInPieces(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 1})
	recs := make([]kfake.Rec, 3000)
	for i := range recs {
		recs[i] = kfake.Rec{Key: []byte(fmt.Sprint(i)), Value: make([]byte, 1000)}
	}
	f.ProduceBatch("t", 0, kfake.BatchOpts{Gzip: true}, recs...)
	produce(f, "t", 1, 5)
	col := newCollector()
	cfg := fastConfig(f, "g", "t")
	cfg.MaxBatchBytes, cfg.MaxBufferedBytes, cfg.MaxBufferedPerPartition = 64<<10, 1<<20, 512<<10
	start(t, cfg, col)
	eventually(t, 20*time.Second, "every record handled", func() bool { return col.count() >= 3005 })
	time.Sleep(200 * time.Millisecond)
	if n := col.count(); n != 3005 {
		t.Fatalf("handled %d records, want 3005 (lost or repeated)", n)
	}
	coverage(t, col, f, "t", 1)
}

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

func TestConsumeEverythingInOrderAndSaveOnShutdown(t *testing.T) {
	leak := goroutineCheck(t)
	f := newFake(t, 3, map[string]int32{"orders": 6})
	n := produce(f, "orders", 6, 50)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "all records", func() bool { return col.count() == n })
	col.inOrder(t)
	if err := r.stop(t); err != nil {
		t.Fatalf("Run after cancel: %v", err)
	}
	for p := int32(0); p < 6; p++ {
		if got := f.Committed("g", "orders", p); got != 50 {
			t.Fatalf("partition %d committed %d, want 50 (next offset to read)", p, got)
		}
	}
	if len(f.Members("g")) != 0 {
		t.Fatal("member must leave the group on shutdown")
	}
	f.Close()
	leak()
}

func TestConnectionsScaleWithBrokersNotPartitions(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"orders": 30})
	produce(f, "orders", 30, 1)
	col := newCollector()
	start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "all records", func() bool { return col.count() == 30 })
	time.Sleep(200 * time.Millisecond)
	total := 0
	for b := int32(0); b < 3; b++ {
		total += f.ConnCount(b)
	}
	if total != 4 { // 3 fetch connections + 1 dedicated coordinator connection; the bootstrap one is closed
		t.Fatalf("%d connections for 30 partitions on 3 brokers, want 4", total)
	}
}

func TestMaxWorkersCapsConcurrencyKeepsOrder(t *testing.T) {
	f := newFake(t, 2, map[string]int32{"orders": 6})
	n := produce(f, "orders", 6, 30)
	var cur, peak atomic.Int32
	col := newCollector()
	col.hook = func(ctx context.Context, r Record) error {
		c := cur.Add(1)
		for {
			p := peak.Load()
			if c <= p || peak.CompareAndSwap(p, c) {
				break
			}
		}
		time.Sleep(200 * time.Microsecond)
		cur.Add(-1)
		return nil
	}
	cfg := fastConfig(f, "g", "orders")
	cfg.MaxWorkers = 2
	start(t, cfg, col)
	eventually(t, 10*time.Second, "all", func() bool { return col.count() == n })
	col.inOrder(t)
	if p := peak.Load(); p > 2 || p < 2 {
		t.Fatalf("peak concurrency %d, want exactly MaxWorkers=2", p)
	}
}

func TestStartOffsetLatest(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 5)
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.StartOffset = Latest
	start(t, cfg, col)
	eventually(t, 10*time.Second, "stable", func() bool { return f.Stable("g", 1) })
	time.Sleep(200 * time.Millisecond)
	f.Produce("orders", 0, kfake.Rec{Value: []byte("new")})
	eventually(t, 5*time.Second, "new record", func() bool { return col.has("orders", 0, 5) })
	if col.count() != 1 {
		t.Fatalf("Latest must skip old records, got %d", col.count())
	}
}

func TestResumeFromSavedOffsets(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 10)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "first run", func() bool { return col.count() == 10 })
	r.stop(t)
	produce(f, "orders", 1, 5)
	col2 := newCollector()
	start(t, fastConfig(f, "g", "orders"), col2)
	eventually(t, 10*time.Second, "second run", func() bool { return col2.count() == 5 })
	if col2.has("orders", 0, 9) || !col2.has("orders", 0, 10) {
		t.Fatal("restart must resume from the saved offset")
	}
}

func TestOffsetResetAfterDeletedData(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 1})
	produce(f, "orders", 1, 5)
	col := newCollector()
	r := start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "first", func() bool { return col.count() == 5 })
	r.stop(t)
	produce(f, "orders", 1, 10)
	f.DeleteRecords("orders", 0, 12) // retention removed offsets 5-11 before the restart
	col2 := newCollector()
	r2 := start(t, fastConfig(f, "g", "orders"), col2)
	ev := watch(r2)
	eventually(t, 10*time.Second, "reset", func() bool { return col2.count() == 3 })
	if !col2.has("orders", 0, 12) || !ev.has(OffsetReset) {
		t.Fatal("must reset to the log start and emit OffsetReset")
	}
}
