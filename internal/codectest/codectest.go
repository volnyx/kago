// Package codectest compresses RecordBatch records sections the way Kafka
// producers do, for tests and the fake cluster. kago itself never compresses.
package codectest

import (
	"bytes"
	"encoding/binary"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// Codec IDs, as in the RecordBatch attributes.
const (
	Gzip   int8 = 1
	Snappy int8 = 2
	LZ4    int8 = 3
	Zstd   int8 = 4
)

// All lists the four codec IDs.
var All = []int8{Gzip, Snappy, LZ4, Zstd}

// Compress compresses b with the codec, Snappy in the Java producer's xerial
// framing.
func Compress(codec int8, b []byte) []byte {
	switch codec {
	case Gzip:
		var buf bytes.Buffer
		w := gzip.NewWriter(&buf)
		w.Write(b)
		w.Close()
		return buf.Bytes()
	case Snappy:
		return SnappyXerial(b, 32<<10)
	case LZ4:
		var buf bytes.Buffer
		w := lz4.NewWriter(&buf)
		w.Write(b)
		w.Close()
		return buf.Bytes()
	case Zstd:
		return ZstdStream(b, 0)
	}
	panic("codectest: unknown codec")
}

// Compressor returns Compress for one codec, for kfake.BatchOpts.Compress.
func Compressor(codec int8) func([]byte) []byte {
	return func(b []byte) []byte { return Compress(codec, b) }
}

// SnappyXerial frames b as the Java producer does: a 16-byte header, then
// Snappy blocks of at most block bytes of input, each with a 4-byte length.
func SnappyXerial(b []byte, block int) []byte {
	out := []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1}
	for len(b) > 0 {
		n := min(block, len(b))
		enc := snappy.Encode(nil, b[:n])
		out = binary.BigEndian.AppendUint32(out, uint32(len(enc)))
		out = append(out, enc...)
		b = b[n:]
	}
	return out
}

// SnappyRaw is one raw Snappy block, as librdkafka writes it.
func SnappyRaw(b []byte) []byte { return snappy.Encode(nil, b) }

// ZstdStream compresses b as a streaming frame (no content size, so the frame
// header carries a window descriptor). window 0 means the encoder's default.
func ZstdStream(b []byte, window int) []byte {
	opts := []zstd.EOption{zstd.WithSingleSegment(false)}
	if window > 0 {
		opts = append(opts, zstd.WithWindowSize(window))
	}
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf, opts...)
	if err != nil {
		panic(err)
	}
	w.Write(b)
	w.Close()
	return buf.Bytes()
}
