// Command kago-tail prints every record of one or more topics.
//
//	kago-tail -brokers localhost:9092 orders                 # private group, nothing saved, from the beginning
//	kago-tail -brokers localhost:9092 -group g orders        # join group g: run three and watch partitions move
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/volnyx/kago"
)

// noStore keeps nothing: a private tail always starts from -from.
type noStore struct{}

func (noStore) Load(context.Context, []kago.TopicPartition) (map[kago.TopicPartition]int64, error) {
	return nil, nil
}
func (noStore) Save(context.Context, kago.Generation, map[kago.TopicPartition]int64) error {
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "kago-tail:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("kago-tail", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokers := fs.String("brokers", "localhost:9092", "comma-separated bootstrap brokers")
	group := fs.String("group", "", "consumer group (default: a private group that saves nothing)")
	from := fs.String("from", "earliest", "earliest or latest, for partitions with no saved offset")
	workers := fs.Int("workers", 0, "MaxWorkers (0 = one per partition)")
	verbose := fs.Bool("v", false, "log kago's internals and print events")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: kago-tail [flags] topic (one consumer reads one topic)")
	}
	cfg := kago.Config{Brokers: strings.Split(*brokers, ","), Topic: fs.Arg(0), GroupID: *group, ClientID: "kago-tail", MaxWorkers: *workers,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if *group == "" {
		cfg.GroupID = fmt.Sprintf("kago-tail-%d", rand.Int64())
		cfg.Offsets = noStore{}
	}
	if *from == "latest" {
		cfg.StartOffset = kago.Latest
	}
	if *verbose {
		cfg.Logger = slog.New(slog.NewTextHandler(stderr, nil))
	}
	cfg.OnAssigned = func(_ context.Context, tps []kago.TopicPartition) { fmt.Fprintf(stderr, "assigned %v\n", tps) }
	var mu sync.Mutex
	c, err := kago.New(cfg, kago.HandlerFunc(func(_ context.Context, r kago.Record) error {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(stdout, "%s-%d@%d\tkey=%q\tvalue=%q\n", r.Topic, r.Partition, r.Offset, r.Key, r.Value)
		return nil
	}))
	if err != nil {
		return err
	}
	if *verbose {
		go func() {
			for e := range c.Events() {
				fmt.Fprintf(stderr, "event %s %v %v\n", e.Kind, e.Partitions, e.Err)
			}
		}()
	}
	return c.Run(ctx)
}
