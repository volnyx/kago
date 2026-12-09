package wire

import (
	"testing"

	"github.com/volnyx/kago/internal/kt"
)

func benchSet(n int, compression int8, headers bool) []byte {
	val := make([]byte, 100)
	rs := make([]BatchRecord, n)
	for i := range rs {
		rs[i] = BatchRecord{OffsetDelta: int32(i), Key: []byte("key"), Value: val}
		if headers {
			rs[i].Headers = []kt.Header{{Key: "h", Value: []byte("v")}}
		}
	}
	return AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: compression, Records: rs})
}

func BenchmarkDecodeRecordSet(b *testing.B) {
	for _, c := range []struct {
		name    string
		comp    int8
		headers bool
	}{{"none", CompressionNone, false}, {"none-headers", CompressionNone, true}, {"gzip", CompressionGzip, false}} {
		set := benchSet(100, c.comp, c.headers)
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(set)))
			for i := 0; i < b.N; i++ {
				res, err := DecodeRecordSet(set, "t", 0, 0)
				if err != nil || len(res.Records) != 100 {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*100), "ns/record")
		})
	}
}
