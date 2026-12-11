package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// A run's log holds, depending on the client:
//
//	RESULT {...}                         Go clients (this binary)
//	JAVA <kafka-consumer-perf-test CSV>  the Java consumer
//	TIME <wall> <user> <sys> <maxrssKiB> GNU time around every client
//	WANT <records>                       written by run.sh before the run
//	FAIL <reason>                        written by run.sh when a run failed
type row struct {
	Workload, Client string
	Rep              int
	Failed           string
	Records          int64
	SteadyRecPerSec  float64 // first record (Go) / partitions assigned (Java) to last record
	SteadyMBPerSec   float64
	TotalSec         float64 // process start to last record, group join included
	CPUSec           float64 // user+sys of the whole process (GNU time)
	MaxRSSMB         float64 // GNU time
	// Go clients only (zero for Java and for logs from older bench builds).
	Runtime    bool
	GCCycles   float64
	GCPauseMs  float64
	AllocBRec  float64
	MallocsRec float64
	PeakHeapMB float64
	Goroutines float64
	NetRxMB    float64
}

func parseLog(path string) (row, error) {
	base := filepath.Base(path)
	name := strings.TrimSuffix(base, ".log")
	i := strings.LastIndex(name, "-")
	if i < 0 {
		return row{}, fmt.Errorf("%s: want <client>-<rep>.log", path)
	}
	rep, _ := strconv.Atoi(name[i+1:])
	r := row{Workload: filepath.Base(filepath.Dir(path)), Client: name[:i], Rep: rep}

	f, err := os.Open(path)
	if err != nil {
		return r, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	var sawResult, sawTime bool
	var want int64
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(line, "RESULT "):
			var res Result
			if err := json.Unmarshal([]byte(line[7:]), &res); err != nil {
				return r, fmt.Errorf("%s: %v", path, err)
			}
			r.Records, r.SteadyRecPerSec, r.SteadyMBPerSec, r.TotalSec = res.Records, res.RecPerSec, res.MBPerSec, res.TotalSec
			r.Runtime = res.AllocBRec > 0
			r.GCCycles, r.GCPauseMs, r.AllocBRec, r.MallocsRec = float64(res.GCCycles), res.GCPauseMs, res.AllocBRec, res.MallocRec
			r.PeakHeapMB, r.Goroutines, r.NetRxMB = res.PeakHeapMB, float64(res.PeakGorout), res.NetRxMB
			sawResult = true
		case strings.HasPrefix(line, "JAVA "):
			// start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg,
			// nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
			f := strings.Split(line[5:], ",")
			if len(f) < 10 {
				continue
			}
			num := func(i int) float64 { v, _ := strconv.ParseFloat(strings.TrimSpace(f[i]), 64); return v }
			r.Records = int64(num(4))
			r.SteadyMBPerSec, r.SteadyRecPerSec = num(8), num(9)
			sawResult = true
		case strings.HasPrefix(line, "TIME "):
			f := strings.Fields(line[5:])
			if len(f) < 4 {
				continue
			}
			num := func(i int) float64 { v, _ := strconv.ParseFloat(f[i], 64); return v }
			r.CPUSec = num(1) + num(2)
			r.MaxRSSMB = num(3) / 1024
			if r.TotalSec == 0 { // Java: whole process, JVM start included
				r.TotalSec = num(0)
			}
			sawTime = true
		case strings.HasPrefix(line, "WANT "):
			want, _ = strconv.ParseInt(line[5:], 10, 64)
		case strings.HasPrefix(line, "FAIL "):
			r.Failed = line[5:]
		}
	}
	if r.Failed == "" && !sawResult {
		r.Failed = "no result line"
	}
	if r.Failed == "" && r.Records < want {
		r.Failed = fmt.Sprintf("consumed %d of %d", r.Records, want)
	}
	if r.Failed == "" && !sawTime {
		r.Failed = "no TIME line"
	}
	return r, sc.Err()
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

func spread(xs []float64) float64 { // (max-min)/median, as a percentage
	if len(xs) < 2 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	m := median(s)
	if m == 0 {
		return 0
	}
	return (s[len(s)-1] - s[0]) / m * 100
}

// summarize reads <dir>/<workload>/<client>-<rep>.log, writes results.jsonl
// next to them, and prints a Markdown table per workload.
func summarize(dir string, w io.Writer) error {
	logs, err := filepath.Glob(filepath.Join(dir, "*", "*.log"))
	if err != nil {
		return err
	}
	var rows []row
	for _, p := range logs {
		r, err := parseLog(p)
		if err != nil {
			return err
		}
		if r.Rep == 0 { // rep 0 is the warm-up
			continue
		}
		rows = append(rows, r)
	}
	jl, err := os.Create(filepath.Join(dir, "results.jsonl"))
	if err != nil {
		return err
	}
	enc := json.NewEncoder(jl)
	for _, r := range rows {
		_ = enc.Encode(r)
	}
	if err := jl.Close(); err != nil {
		return err
	}

	type key struct{ wl, client string }
	groups := map[key][]row{}
	var workloads []string
	seen := map[string]bool{}
	for _, r := range rows {
		k := key{r.Workload, r.Client}
		groups[k] = append(groups[k], r)
		if !seen[r.Workload] {
			seen[r.Workload] = true
			workloads = append(workloads, r.Workload)
		}
	}
	sort.Strings(workloads)

	for _, wl := range workloads {
		type line struct {
			client                               string
			ok, n                                int
			rps, mbps, total, cpuPerM, rss, sprd float64
			fails                                []string
			cores                                float64
			rt                                   bool
			gc, pause, alloc, mallocs, heap, gor float64
			net                                  float64 // MiB received per 1M records
		}
		var lines []line
		for k, rs := range groups {
			if k.wl != wl {
				continue
			}
			l := line{client: k.client, n: len(rs)}
			var rps, mbps, total, cpu, rss, cores []float64
			var gc, pause, alloc, mallocs, heap, gor, net []float64
			for _, r := range rs {
				if r.Failed != "" {
					l.fails = append(l.fails, r.Failed)
					continue
				}
				l.ok++
				rps = append(rps, r.SteadyRecPerSec)
				mbps = append(mbps, r.SteadyMBPerSec)
				total = append(total, r.TotalSec)
				if r.Records > 0 {
					cpu = append(cpu, r.CPUSec/float64(r.Records)*1e6)
				}
				rss = append(rss, r.MaxRSSMB)
				// Go clients: over the steady window (first to last record), so
				// group-join time does not dilute it; startup CPU is small.
				// Java: over the whole process, since JVM start costs real CPU.
				if steady := float64(r.Records) / r.SteadyRecPerSec; r.Runtime && r.SteadyRecPerSec > 0 && steady > 0 {
					cores = append(cores, r.CPUSec/steady)
				} else if r.TotalSec > 0 {
					cores = append(cores, r.CPUSec/r.TotalSec)
				}
				if r.Runtime {
					l.rt = true
					gc, pause, alloc, mallocs = append(gc, r.GCCycles), append(pause, r.GCPauseMs), append(alloc, r.AllocBRec), append(mallocs, r.MallocsRec)
					heap, gor = append(heap, r.PeakHeapMB), append(gor, r.Goroutines)
					if r.Records > 0 {
						net = append(net, r.NetRxMB/float64(r.Records)*1e6)
					}
				}
			}
			l.cores = median(cores)
			l.gc, l.pause, l.alloc, l.mallocs = median(gc), median(pause), median(alloc), median(mallocs)
			l.heap, l.gor, l.net = median(heap), median(gor), median(net)
			l.rps, l.mbps, l.total, l.cpuPerM, l.rss, l.sprd = median(rps), median(mbps), median(total), median(cpu), median(rss), spread(rps)
			lines = append(lines, l)
		}
		sort.Slice(lines, func(i, j int) bool { return lines[i].rps > lines[j].rps })

		fmt.Fprintf(w, "\n### %s\n\n", wl)
		fmt.Fprintln(w, "| client | records/s (steady) | MiB/s | spread | total s | CPU s per 1M records | max RSS MiB | runs ok |")
		fmt.Fprintln(w, "|---|---:|---:|---:|---:|---:|---:|---:|")
		for _, l := range lines {
			if l.ok == 0 {
				fmt.Fprintf(w, "| %s | failed: %s | | | | | | 0/%d |\n", l.client, strings.Join(dedupe(l.fails), "; "), l.n)
				continue
			}
			fmt.Fprintf(w, "| %s | %.0f | %.1f | %.0f%% | %.2f | %.2f | %.0f | %d/%d |\n",
				l.client, l.rps, l.mbps, l.sprd, l.total, l.cpuPerM, l.rss, l.ok, l.n)
		}
		fmt.Fprintf(w, "\nFootprint, %s (medians; cores = CPU s / steady s for Go clients, / total s for Java; Go runtime columns are for Go clients only):\n\n", wl)
		fmt.Fprintln(w, "| client | cores used | CPU s per 1M | max RSS MiB | peak heap MiB | alloc B/record | allocs/record | GC cycles | GC pause ms | goroutines | MiB received per 1M |")
		fmt.Fprintln(w, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
		for _, l := range lines {
			if l.ok == 0 {
				continue
			}
			if !l.rt {
				fmt.Fprintf(w, "| %s | %.2f | %.2f | %.0f | – | – | – | – | – | – | – |\n", l.client, l.cores, l.cpuPerM, l.rss)
				continue
			}
			fmt.Fprintf(w, "| %s | %.2f | %.2f | %.0f | %.0f | %.0f | %.2f | %.0f | %.1f | %.0f | %.0f |\n",
				l.client, l.cores, l.cpuPerM, l.rss, l.heap, l.alloc, l.mallocs, l.gc, l.pause, l.gor, l.net)
		}
	}
	return nil
}

func dedupe(xs []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, x := range xs {
		if !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	return out
}
