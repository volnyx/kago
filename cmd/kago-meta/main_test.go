package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
)

func TestMetaPrintsBrokersAndLeaders(t *testing.T) {
	f, err := kfake.New(kfake.Config{Brokers: 2, Topics: map[string]int32{"orders": 2}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := run(ctx, []string{"-brokers", f.Addrs()[0], "-topics", "orders"}, &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"broker 0", "broker 1", "orders-0", "orders-1", "leader 1"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in:\n%s", want, out.String())
		}
	}
}
