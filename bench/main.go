// Command bench measures how fast Kafka consumer clients read one topic.
//
// Every client runs the same job: join a fresh consumer group, read the topic
// from the beginning, and stop once -records records were handed to the
// application. The "handler" only counts records and bytes, so the numbers
// measure the client, not the application.
//
//	bench -client kago -brokers kafka:9092 -topic t -group g -records 1000000
//	bench summarize ./results/<run>
//	bench produce-golden BROKERS TOPIC CODEC N   # thirdparty build only
//
// Third-party clients are compiled only with -tags thirdparty (see
// Dockerfile), so the harness and the kago client build without their modules.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"runtime/trace"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// counters are striped by partition so concurrent clients do not contend on
// one cache line; each stripe is padded to 64 bytes.
type counters struct{ parts [256]stripe }

type stripe struct {
	n, b atomic.Int64
	_    [48]byte
}

func (c *counters) add(partition int32, size int) {
	if handlerCost != nil {
		handlerCost()
	}
	s := &c.parts[int(partition)&255]
	s.n.Add(1)
	s.b.Add(int64(size))
}

func (c *counters) total() (n, b int64) {
	for i := range c.parts {
		n += c.parts[i].n.Load()
		b += c.parts[i].b.Load()
	}
	return n, b
}

type opts struct {
	brokers []string
	topic   string
	group   string
	records int64
}

// runFunc consumes until ctx is cancelled, reporting every record to c.
type runFunc func(ctx context.Context, o opts, c *counters) error

var clients = map[string]runFunc{}

// handlerCost, when set, runs inside every record's handler before it is
// counted: -handler-sleep models a handler that waits on I/O, -handler-spin
// one that burns CPU. Each client calls it wherever its usual consumption
// pattern runs the handler: kago from one worker per partition, Sarama from
// one goroutine per claimed partition, and franz-go, kafka-go and
// confluent-kafka-go from their single poll loop.
var handlerCost func()

func spin(d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); {
	}
}

// Result is one run, printed as a single "RESULT {...}" line.
type Result struct {
	Client     string  `json:"client"`
	Topic      string  `json:"topic"`
	Records    int64   `json:"records"`
	Bytes      int64   `json:"bytes"`
	TotalSec   float64 `json:"total_s"`         // process start to last record (includes group join)
	SteadySec  float64 `json:"steady_s"`        // first record to last record
	RecPerSec  float64 `json:"rec_per_s"`       // steady-state
	MBPerSec   float64 `json:"mb_per_s"`        // steady-state, MiB of record values
	UserCPU    float64 `json:"user_cpu_s"`      // process, until the last record
	SysCPU     float64 `json:"sys_cpu_s"`       // process, until the last record
	MaxRSSMB   float64 `json:"max_rss_mb"`      // peak resident memory
	GCCycles   uint32  `json:"gc_cycles"`       // Go GC cycles during the run
	GCPauseMs  float64 `json:"gc_pause_ms"`     // total stop-the-world GC pause during the run
	AllocBRec  float64 `json:"alloc_b_per_rec"` // heap bytes allocated per record
	MallocRec  float64 `json:"mallocs_per_rec"` // heap objects allocated per record
	PeakHeapMB float64 `json:"peak_heap_mb"`    // largest live+unswept heap seen (sampled every 50 ms)
	PeakGorout int     `json:"peak_goroutines"` // most goroutines seen (sampled every 50 ms)
	NetRxMB    float64 `json:"net_rx_mb"`       // bytes received on the container's interfaces, MiB
	GoVersion  string  `json:"go_version"`      // toolchain
	GOMAXPROCS int     `json:"gomaxprocs"`      // CPUs Go used
}

// produceGolden writes kago's golden records with librdkafka; set by the
// thirdparty build.
var produceGolden func(args []string) error

func main() {
	if len(os.Args) > 1 && os.Args[1] == "produce-golden" {
		if produceGolden == nil {
			fmt.Fprintln(os.Stderr, "produce-golden needs the thirdparty build")
			os.Exit(2)
		}
		if err := produceGolden(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "produce-golden:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "summarize" {
		if err := summarize(os.Args[2], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "summarize:", err)
			os.Exit(1)
		}
		return
	}

	client := flag.String("client", "kago", "client to run: "+strings.Join(clientNames(), ", "))
	brokers := flag.String("brokers", "localhost:9092", "comma-separated bootstrap brokers")
	topic := flag.String("topic", "", "topic to consume")
	group := flag.String("group", "", "consumer group ID (use a fresh one per run)")
	records := flag.Int64("records", 0, "stop after this many records")
	timeout := flag.Duration("timeout", 10*time.Minute, "give up after this long")
	sleep := flag.Duration("handler-sleep", 0, "sleep this long in every record's handler (I/O-bound handler)")
	spinFor := flag.Duration("handler-spin", 0, "busy-wait this long in every record's handler (CPU-bound handler)")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the run to this file")
	traceFile := flag.String("trace", "", "write a Go execution trace of the run to this file")
	flag.Parse()
	switch {
	case *sleep > 0:
		d := *sleep
		handlerCost = func() { time.Sleep(d) }
	case *spinFor > 0:
		d := *spinFor
		handlerCost = func() { spin(d) }
	}
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "cpuprofile:", err)
			os.Exit(2)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			fmt.Fprintln(os.Stderr, "cpuprofile:", err)
			os.Exit(2)
		}
		stopProfile = func() { pprof.StopCPUProfile(); f.Close() }
	}
	if *traceFile != "" {
		f, err := os.Create(*traceFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "trace:", err)
			os.Exit(2)
		}
		if err := trace.Start(f); err != nil {
			fmt.Fprintln(os.Stderr, "trace:", err)
			os.Exit(2)
		}
		prev := stopProfile
		stopProfile = func() { trace.Stop(); f.Close(); prev() }
	}

	run, ok := clients[*client]
	if !ok || *topic == "" || *group == "" || *records <= 0 {
		fmt.Fprintf(os.Stderr, "usage: bench -client {%s} -topic T -group G -records N\n", strings.Join(clientNames(), "|"))
		os.Exit(2)
	}
	o := opts{brokers: strings.Split(*brokers, ","), topic: *topic, group: *group, records: *records}

	start := time.Now()
	var c counters
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	gcBefore, pauseBefore, allocBefore, mallocBefore := ms.NumGC, ms.PauseTotalNs, ms.TotalAlloc, ms.Mallocs
	rxBefore := netRx()
	heapSample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	var peakHeap uint64
	peakG, ticks := 0, 0

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- run(ctx, o, &c) }()

	// Poll the counters every 2 ms: cheaper than checking in the hot path, and
	// accurate to within 2 ms on runs that last seconds.
	var first time.Time
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(*timeout)
	for {
		select {
		case <-tick.C:
			if ticks++; ticks%25 == 1 { // every 50 ms, without stopping the world
				metrics.Read(heapSample)
				peakHeap = max(peakHeap, heapSample[0].Value.Uint64())
				peakG = max(peakG, runtime.NumGoroutine())
			}
			n, b := c.total()
			if n > 0 && first.IsZero() {
				first = time.Now()
			}
			if n >= o.records {
				end := time.Now()
				var ru syscall.Rusage
				_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
				runtime.ReadMemStats(&ms)
				steady := end.Sub(first).Seconds()
				r := Result{
					Client: *client, Topic: o.topic, Records: n, Bytes: b,
					TotalSec: end.Sub(start).Seconds(), SteadySec: steady,
					RecPerSec: float64(n) / steady, MBPerSec: float64(b) / steady / (1 << 20),
					UserCPU:  float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6,
					SysCPU:   float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6,
					MaxRSSMB: float64(ru.Maxrss) / 1024, // Linux reports KiB
					GCCycles: ms.NumGC - gcBefore, GoVersion: runtime.Version(), GOMAXPROCS: runtime.GOMAXPROCS(0),
					GCPauseMs:  float64(ms.PauseTotalNs-pauseBefore) / 1e6,
					AllocBRec:  float64(ms.TotalAlloc-allocBefore) / float64(n),
					MallocRec:  float64(ms.Mallocs-mallocBefore) / float64(n),
					PeakHeapMB: float64(max(peakHeap, ms.HeapAlloc)) / (1 << 20),
					PeakGorout: max(peakG, runtime.NumGoroutine()),
					NetRxMB:    float64(netRx()-rxBefore) / (1 << 20),
				}
				out, _ := json.Marshal(r)
				fmt.Println("RESULT " + string(out))
				stopProfile()
				// Exit without a graceful close: shutdown time is not what we measure.
				os.Exit(0)
			}
		case err := <-errc:
			n, _ := c.total()
			fmt.Fprintf(os.Stderr, "client %s stopped after %d records: %v\n", *client, n, err)
			os.Exit(1)
		case <-deadline:
			n, _ := c.total()
			fmt.Fprintf(os.Stderr, "client %s timed out after %d of %d records\n", *client, n, o.records)
			os.Exit(1)
		}
	}
}

// stopProfile flushes the CPU profile, if any, before the process exits.
var stopProfile = func() {}

func clientNames() []string {
	names := make([]string, 0, len(clients)+1)
	for n := range clients {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// netRx returns the bytes received on every interface but loopback, from
// /proc/net/dev (0 where that is unavailable). In a container that is the
// client's network traffic: fetch responses plus group protocol.
func netRx() uint64 {
	b, err := os.ReadFile("/proc/net/dev")
	if err != nil {
		return 0
	}
	var total uint64
	for _, line := range strings.Split(string(b), "\n") {
		name, rest, ok := strings.Cut(line, ":")
		if !ok || strings.TrimSpace(name) == "lo" {
			continue
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			continue
		}
		v, _ := strconv.ParseUint(f[0], 10, 64)
		total += v
	}
	return total
}
