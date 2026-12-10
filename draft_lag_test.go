package kago

import (
	"context"
	"testing"
	"time"
)

// Lag is a metric, not health: kago.consumer.lag reports the latest high
// watermark minus the next offset to process (per partition when the
// partition attribute is on), and drains to zero once processing catches up.
func TestLagIsAMetric(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"t": 2})
	produce(f, "t", 2, 50)
	gate := make(chan struct{})
	h := HandlerFunc(func(ctx context.Context, r Record) error {
		if r.Partition == 0 && r.Offset == 1 {
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	tm := newTestMetrics()
	cfg := fastConfig(f, "g", "t")
	cfg.Metrics = WithPartitionAttr(tm)
	start(t, cfg, h)
	eventually(t, 10*time.Second, "lag on the blocked partition only", func() bool {
		return tm.gauge("kago.consumer.lag", "0") == 49 && tm.gauge("kago.consumer.lag", "1") == 0
	})
	close(gate)
	eventually(t, 10*time.Second, "lag drains", func() bool { return tm.gauge("kago.consumer.lag", "0") == 0 })
}
