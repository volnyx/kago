package kago

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"
)

// countingHandler counts log records at or above warn level.
type countingHandler struct {
	mu   sync.Mutex
	warn int
	msgs map[string]int
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn {
		h.mu.Lock()
		h.warn++
		if h.msgs == nil {
			h.msgs = map[string]int{}
		}
		h.msgs[r.Message]++
		h.mu.Unlock()
	}
	return nil
}
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }

func (h *countingHandler) snapshot() (int, map[string]int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	m := map[string]int{}
	for k, v := range h.msgs {
		m[k] = v
	}
	return h.warn, m
}

// S3: a full-cluster outage with dozens of retries produces a handful of
// warn-level lines (state transitions), not one per retry.
func TestOutageDoesNotStormLogs(t *testing.T) {
	f := newFake(t, 3, map[string]int32{"t": 6})
	produce(f, "t", 6, 5)
	col := newCollector()
	h := &countingHandler{}
	cfg := fastConfig(f, "g", "t")
	cfg.Logger = slog.New(h)
	cfg.MaxUnavailable = time.Minute
	start(t, cfg, col)
	eventually(t, 10*time.Second, "consumed", func() bool { return col.count() == 30 })
	before, _ := h.snapshot()
	f.KillBroker(0) // the whole cluster, coordinator included
	f.KillBroker(1)
	f.KillBroker(2)
	time.Sleep(3 * time.Second) // ~30-300 retries at the test backoff of 10-100 ms
	after, msgs := h.snapshot()
	if n := after - before; n > 12 {
		t.Fatalf("%d warn+ log lines during a 3 s outage: %v", n, msgs)
	}
	t.Logf("warn+ lines during the outage: %d %v", after-before, msgs)
}
