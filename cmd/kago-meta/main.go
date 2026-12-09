// Command kago-meta prints a cluster's brokers and partition leaders.
//
//	kago-meta -brokers localhost:9092 -topics orders
//	kago-meta -brokers localhost:9092 -topics orders -watch   # reprint on every metadata change
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"time"

	"github.com/volnyx/kago/internal/cluster"
	"github.com/volnyx/kago/internal/conn"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "kago-meta:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("kago-meta", flag.ContinueOnError)
	brokers := fs.String("brokers", "localhost:9092", "comma-separated bootstrap brokers")
	topics := fs.String("topics", "", "comma-separated topics")
	watch := fs.Bool("watch", false, "keep running and print every new snapshot")
	every := fs.Duration("every", 2*time.Second, "refresh interval with -watch")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topics == "" {
		return fmt.Errorf("-topics is required")
	}
	cl := cluster.New(cluster.Options{Seeds: strings.Split(*brokers, ","), Topics: strings.Split(*topics, ","),
		MaxAge: *every, Conn: conn.Options{ClientID: "kago-meta"}})
	cl.Start(ctx)
	defer cl.Close()
	select {
	case <-cl.Ready():
	case err := <-cl.Fatal():
		return err
	case <-ctx.Done():
		return nil
	}
	<-cl.Updates() // the first snapshot, printed below
	show(out, cl.Snapshot())
	if !*watch {
		return nil
	}
	for {
		select {
		case s := <-cl.Updates():
			show(out, s)
		case err := <-cl.Fatal():
			return err
		case <-ctx.Done():
			return nil
		}
	}
}

func show(out io.Writer, s *cluster.Snapshot) {
	fmt.Fprintf(out, "--- snapshot v%d at %s\n", s.Version, time.Now().Format(time.TimeOnly))
	var ids []int
	for id := range s.Brokers {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	for _, id := range ids {
		fmt.Fprintf(out, "broker %d  %s\n", id, s.Brokers[int32(id)])
	}
	var tps []string
	for tp, l := range s.Leaders {
		leader := fmt.Sprint(l.ID)
		if l.ID < 0 {
			leader = "none"
		}
		tps = append(tps, fmt.Sprintf("%-30s leader %-4s epoch %d", tp.String(), leader, l.Epoch))
	}
	sort.Strings(tps)
	for _, l := range tps {
		fmt.Fprintln(out, l)
	}
}
