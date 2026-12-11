//go:build thirdparty

package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/volnyx/kago"
)

// FRANZ_GUARDED=1 wraps each franz-go record in the per-record work kago does
// around a Handle call, to test whether that work explains kago's extra CPU:
// a kago.Record copied by value through the kago.Handler interface, a
// revocation and ctx check, a retry loop, panic recovery, and the two atomic
// adds of kago's stuck-handler counter. FRANZ_GUARDED=marks also marks every
// handled record for commit (kgo.AutoCommitMarks), kago's exact commit point.
var franzGuarded = os.Getenv("FRANZ_GUARDED")

type franzGuard struct {
	seq     atomic.Uint64
	revoked atomic.Bool
	_       [48]byte
}

var franzGuards [256]franzGuard

func franzGuardedHandle(ctx context.Context, cl **kgo.Client, c *counters) func(*kgo.Record) {
	h := kago.Handler(kago.HandlerFunc(func(_ context.Context, r kago.Record) error {
		c.add(r.Partition, len(r.Value))
		return nil
	}))
	marks := franzGuarded == "marks"
	return func(r *kgo.Record) {
		g := &franzGuards[uint32(r.Partition)%256]
		if g.revoked.Load() || ctx.Err() != nil {
			return
		}
		rec := kago.Record{
			Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
			Key: r.Key, Value: r.Value, Timestamp: r.Timestamp,
		}
		var t0 time.Time
		if franzMetrics {
			t0 = time.Now()
		}
		for attempt := 0; ; attempt++ {
			err := franzGuardedCall(ctx, h, rec, g)
			if err == nil || attempt >= 3 {
				break
			}
		}
		if franzMetrics {
			handlerTiming.Record(time.Since(t0).Seconds(), nil)
		}
		if marks {
			(*cl).MarkCommitRecords(r)
		}
	}
}

func franzGuardedCall(ctx context.Context, h kago.Handler, rec kago.Record, g *franzGuard) (err error) {
	g.seq.Add(1) // odd: a call is in flight
	defer g.seq.Add(1)
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("handler panic: %v", v)
		}
	}()
	return h.Handle(ctx, rec)
}
