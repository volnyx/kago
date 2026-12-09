package main

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func TestTailPrintsEveryPartition(t *testing.T) {
	f, err := kfake.New(kfake.Config{Brokers: 2, Topics: map[string]int32{"orders": 3}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for p := int32(0); p < 3; p++ {
		f.Produce("orders", p, kfake.Rec{Value: []byte("hello")})
	}
	ctx, cancel := context.WithCancel(context.Background())
	out, errs := &syncBuf{}, &syncBuf{}
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"-brokers", strings.Join(f.Addrs(), ","), "orders"}, out, errs) }()
	deadline := time.Now().Add(10 * time.Second)
	for strings.Count(out.String(), "\n") < 3 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"orders-0@0", "orders-1@0", "orders-2@0"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %s in:\n%s", want, out.String())
		}
	}
	if f.Committed(strings.TrimSpace(""), "orders", 0) != -1 {
		t.Fatal("a private tail must not commit")
	}
}
