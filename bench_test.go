package kago

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

type benchOrder struct {
	ID       int     `json:"id"`
	Customer string  `json:"customer"`
	Amount   float64 `json:"amount"`
	Items    []int   `json:"items"`
}

var benchValue = []byte(`{"id":12345,"customer":"customer-00042","amount":129.95,"items":[1,2,3,4,5]}`)

// BenchmarkHandlerDecode compares a raw handler with Typed + JSON on one record.
func BenchmarkHandlerDecode(b *testing.B) {
	ctx := context.Background()
	rec := Record{Topic: "orders", Value: benchValue}
	b.Run("raw", func(b *testing.B) {
		var n int
		h := HandlerFunc(func(ctx context.Context, r Record) error { n += len(r.Value); return nil })
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			h.Handle(ctx, rec)
		}
	})
	b.Run("typed-json", func(b *testing.B) {
		var n int
		h := Typed(JSON[benchOrder](), func(ctx context.Context, m Message[benchOrder]) error { n += m.Value.ID; return nil })
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			h.Handle(ctx, rec)
		}
	})
	b.Run("typed-func", func(b *testing.B) { // the generic adapter alone, with a trivial decoder
		var n int
		h := Typed(DecodeFunc[int](func(v []byte) (int, error) { return len(v), nil }), func(ctx context.Context, m Message[int]) error { n += m.Value; return nil })
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			h.Handle(ctx, rec)
		}
	})
}

// BenchmarkEndToEnd measures records/s from a fake cluster through the whole client.
func BenchmarkEndToEnd(b *testing.B) {
	const parts = 6
	f, err := kfake.New(kfake.Config{Brokers: 3, Topics: map[string]int32{"orders": parts}})
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	perPart := b.N/parts + 1
	val := make([]byte, 100)
	for p := int32(0); p < parts; p++ {
		for left := perPart; left > 0; {
			n := min(left, 500)
			recs := make([]kfake.Rec, n)
			for i := range recs {
				recs[i] = kfake.Rec{Value: val}
			}
			f.Produce("orders", p, recs...)
			left -= n
		}
	}
	total := int64(perPart * parts)
	var got atomic.Int64
	done := make(chan struct{})
	c, err := New(Config{Brokers: f.Addrs(), GroupID: "bench", Topic: "orders", FetchMaxWait: 10 * time.Millisecond, Logger: quiet},
		HandlerFunc(func(ctx context.Context, r Record) error {
			if got.Add(1) == total {
				close(done)
			}
			return nil
		}))
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.ReportAllocs()
	b.ResetTimer()
	go c.Run(ctx)
	select {
	case <-done:
	case <-time.After(5 * time.Minute):
		b.Fatal(fmt.Sprintf("consumed %d of %d", got.Load(), total))
	}
	b.StopTimer()
	b.ReportMetric(float64(total)/b.Elapsed().Seconds(), "records/s")
}
