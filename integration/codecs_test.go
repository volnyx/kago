//go:build integration

package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/wire"
)

var codecNames = []string{"gzip", "snappy", "lz4", "zstd"}

var codecIDs = map[string]byte{"gzip": 1, "snappy": 2, "lz4": 3, "zstd": 4}

// produceCodec writes values "<prefix>-<i>" through the Java console producer
// with one compression codec. It must be --compression-codec: the tool sets
// compression.type from that flag (default none) over any --producer-property.
func produceCodec(t *testing.T, container, topic, codec, prefix string, n int) []string {
	var vals []string
	for i := 0; i < n; i++ {
		vals = append(vals, fmt.Sprintf("%s-%d-%s", prefix, i, strings.Repeat("x", 100)))
	}
	kafkaTool(t, container, strings.Join(vals, "\n")+"\n", "kafka-console-producer.sh", "--topic", topic,
		"--compression-codec", codec, "--producer-property", "linger.ms=100")
	return vals
}

// Every codec the Java producer writes is consumed with no setup.
func TestSingleConsumeEveryCodec(t *testing.T) {
	for _, codec := range codecNames {
		t.Run(codec, func(t *testing.T) {
			topic := uniq(t)
			createTopic(t, single, topic, 2, 1)
			vals := produceCodec(t, single, topic, codec, "v", 500)
			s := &sink{seen: map[string]int{}}
			start(t, "g-"+topic, topic, s, nil)
			eventually(t, 60*time.Second, "all "+codec+" records", func() bool { return s.covers(vals) })
		})
	}
}

// goldenRecord is record i of the golden batches; bench/golden_thirdparty.go
// and internal/wire's golden test use the same text.
func goldenRecord(i int) (key, value string) {
	return fmt.Sprintf("k%03d", i), fmt.Sprintf("golden record %03d %s", i, strings.Repeat("lorem ipsum ", 15))
}

const goldenRecords = 200

// TestCaptureGolden writes internal/wire/testdata/golden/<producer>-<codec>.batch:
// the raw record set of partition 0, fetched from a real broker after the Java
// console producer or librdkafka (the bench image) wrote the golden records.
// It runs only when asked:
//
//	KAGO_CAPTURE_GOLDEN=1 KAGO_BENCH_IMAGE=kago-bench:rev96 go test -tags integration -run TestCaptureGolden ./integration
func TestCaptureGolden(t *testing.T) {
	if os.Getenv("KAGO_CAPTURE_GOLDEN") != "1" {
		t.Skip("set KAGO_CAPTURE_GOLDEN=1 to capture golden batches")
	}
	img := os.Getenv("KAGO_BENCH_IMAGE")
	if img == "" {
		t.Fatal("KAGO_BENCH_IMAGE names the bench image with the librdkafka producer")
	}
	dir := filepath.Join("..", "internal", "wire", "testdata", "golden")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	var lines []string
	for i := 0; i < goldenRecords; i++ {
		k, v := goldenRecord(i)
		lines = append(lines, k+":"+v)
	}
	for _, producer := range []string{"java", "librdkafka"} {
		for _, codec := range codecNames {
			topic := fmt.Sprintf("golden-%s-%s-%d", producer, codec, time.Now().UnixNano())
			createTopic(t, single, topic, 1, 1)
			switch producer {
			case "java":
				kafkaTool(t, single, strings.Join(lines, "\n")+"\n", "kafka-console-producer.sh", "--topic", topic,
					"--property", "parse.key=true", "--property", "key.separator=:",
					"--compression-codec", codec, "--producer-property", "linger.ms=200")
			case "librdkafka":
				out := docker(t, "", "run", "--rm", "--network", "container:"+single, img,
					"bench", "produce-golden", "localhost:9092", topic, codec, fmt.Sprint(goldenRecords))
				t.Log(strings.TrimSpace(out))
			}
			set := fetchRaw(t, topic)
			res, err := wire.DecodeRecordSet(set, topic, 0, 0)
			if err != nil || len(res.Records) != goldenRecords {
				t.Fatalf("%s %s: %v, %d records", producer, codec, err, len(res.Records))
			}
			if got := set[22] & 7; got != codecIDs[codec] {
				t.Fatalf("%s %s: first batch has codec %d", producer, codec, got)
			}
			file := filepath.Join(dir, producer+"-"+codec+".batch")
			if err := os.WriteFile(file, set, 0o644); err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: %d bytes", file, len(set))
		}
	}
}

// fetchRaw returns partition 0's record set from offset 0, as the broker sent it.
func fetchRaw(t *testing.T, topic string) []byte {
	cl, _ := snapshot(t, topic)
	req := &wire.FetchRequest{ReplicaID: -1, MaxWaitMs: 500, MinBytes: 1, MaxBytes: 16 << 20, SessionEpoch: -1,
		Topics: []wire.FetchTopic{{Name: topic, Partitions: []wire.FetchPartition{{
			Partition: 0, CurrentLeaderEpoch: -1, FetchOffset: 0, LogStartOffset: -1, PartitionMaxBytes: 16 << 20}}}}}
	var resp wire.FetchResponse
	if err := cl.Do(context.Background(), req, &resp); err != nil {
		t.Fatal(err)
	}
	p := resp.Topics[0].Partitions[0]
	if p.ErrorCode != wire.None || len(p.Records) == 0 {
		t.Fatalf("fetch %s: %v, %d bytes", topic, p.ErrorCode, len(p.Records))
	}
	return p.Records
}
