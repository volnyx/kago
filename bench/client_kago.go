package main

import (
	"context"
	"io"
	"log/slog"

	"github.com/volnyx/kago"
)

func init() { clients["kago"] = runKago }

// runKago uses kago's defaults: cooperative-sticky, one worker per partition,
// 64 MiB buffer budget, periodic commits every 5 s.
func runKago(ctx context.Context, o opts, c *counters) error {
	cons, err := kago.New(kago.Config{
		Brokers: o.brokers,
		GroupID: o.group,
		Topic:   o.topic,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, kago.HandlerFunc(func(_ context.Context, r kago.Record) error {
		c.add(r.Partition, len(r.Value))
		return nil
	}))
	if err != nil {
		return err
	}
	return cons.Run(ctx)
}
