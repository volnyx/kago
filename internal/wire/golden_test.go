package wire

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// goldenRecord is record i of the golden batches; integration/codecs_test.go
// and bench/golden_thirdparty.go write the same text.
func goldenRecord(i int) (key, value string) {
	return fmt.Sprintf("k%03d", i), fmt.Sprintf("golden record %03d %s", i, strings.Repeat("lorem ipsum ", 15))
}

// TestGoldenProducerBatches decodes record sets that real producers wrote:
// the Java console producer and librdkafka, in every codec, fetched raw from
// Kafka 4.0 (integration TestCaptureGolden). Both Snappy framings appear here:
// the Java producer's xerial framing and librdkafka's.
func TestGoldenProducerBatches(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("testdata", "golden", "*.batch"))
	if len(files) != 8 {
		t.Fatalf("want 8 golden files (java and librdkafka x 4 codecs), found %d", len(files))
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			set, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			res, err := DecodeRecordSet(set, "t", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Records) != 200 || res.Next != 200 {
				t.Fatalf("%d records, next %d", len(res.Records), res.Next)
			}
			for i, r := range res.Records {
				k, v := goldenRecord(i)
				if r.Offset != int64(i) || string(r.Key) != k || string(r.Value) != v {
					t.Fatalf("record %d: offset %d key %q", i, r.Offset, r.Key)
				}
			}
			// Every batch really is compressed with the codec in the name.
			want := map[string]int8{"gzip": CompressionGzip, "snappy": CompressionSnappy, "lz4": CompressionLZ4, "zstd": CompressionZstd}[strings.TrimSuffix(strings.SplitN(filepath.Base(file), "-", 2)[1], ".batch")]
			for b := set; len(b) >= batchHeaderLen; {
				n := 12 + int(uint32(b[8])<<24|uint32(b[9])<<16|uint32(b[10])<<8|uint32(b[11]))
				if got := int8(b[attrOffset+1] & 7); got != want {
					t.Fatalf("batch codec %d, want %d", got, want)
				}
				if want == CompressionSnappy {
					t.Logf("snappy xerial framing: %v", bytes.HasPrefix(b[batchHeaderLen:], xerialMagic))
				}
				b = b[min(n, len(b)):]
			}
		})
	}
}
