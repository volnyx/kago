package kago

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

// P2: OffsetCommit carries the leader epoch of the last processed record's
// batch, and follows a leader change.
func TestCommitCarriesLeaderEpoch(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 1})
	produce(f, "t", 1, 5)
	col := newCollector()
	start(t, fastConfig(f, "g", "t"), col)
	eventually(t, 10*time.Second, "first commit", func() bool { return f.Committed("g", "t", 0) == 5 })
	_, e1 := f.Leader("t", 0)
	if got := f.CommittedEpoch("g", "t", 0); got != e1 {
		t.Fatalf("committed epoch %d, want %d", got, e1)
	}
	leader, _ := f.Leader("t", 0)
	f.MoveLeader("t", 0, (leader+1)%3)
	_, e2 := f.Leader("t", 0)
	if e2 <= e1 {
		t.Fatalf("leader epoch did not advance: %d -> %d", e1, e2)
	}
	produce(f, "t", 1, 5)
	eventually(t, 10*time.Second, "second commit", func() bool { return f.Committed("g", "t", 0) == 10 })
	eventually(t, 5*time.Second, "epoch follows the new leader", func() bool { return f.CommittedEpoch("g", "t", 0) == e2 })
}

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
