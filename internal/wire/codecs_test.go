package wire

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/volnyx/kago/internal/codectest"
	"github.com/volnyx/kago/internal/kt"
)

// bigRecs returns n records with compressible values of size bytes.
func bigRecs(n, size int) []BatchRecord {
	out := make([]BatchRecord, n)
	for i := range out {
		v := bytes.Repeat([]byte(fmt.Sprintf("{\"n\":%d,\"pad\":\"", i)), 1+size/12)[:size]
		out[i] = BatchRecord{OffsetDelta: int32(i), TimestampDelta: int64(i), Key: []byte(fmt.Sprint(i)), Value: v,
			Headers: []kt.Header{{Key: "h", Value: []byte("v")}}}
	}
	return out
}

type codecCase struct {
	name     string
	id       int8
	compress func([]byte) []byte
}

func codecCases() []codecCase {
	return []codecCase{
		{"gzip", CompressionGzip, codectest.Compressor(codectest.Gzip)},
		{"snappy-xerial", CompressionSnappy, codectest.Compressor(codectest.Snappy)},
		{"snappy-raw", CompressionSnappy, codectest.SnappyRaw},
		{"lz4", CompressionLZ4, codectest.Compressor(codectest.LZ4)},
		{"zstd", CompressionZstd, codectest.Compressor(codectest.Zstd)},
	}
}

func TestBuiltinCodecsDecodeEveryRecord(t *testing.T) {
	for _, c := range codecCases() {
		t.Run(c.name, func(t *testing.T) {
			rs := bigRecs(2000, 300)
			set := AppendBatch(nil, BatchSpec{BaseOffset: 100, Compression: c.id, Compress: c.compress, Records: rs})
			set = AppendBatch(set, BatchSpec{BaseOffset: 2100, Compression: c.id, Compress: c.compress, Records: bigRecs(10, 50)})
			res, err := DecodeRecordSet(set, "t", 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Records) != 2010 || res.Next != 2110 {
				t.Fatalf("got %d records, next %d", len(res.Records), res.Next)
			}
			for i, r := range res.Records[:2000] {
				if r.Offset != int64(100+i) || !bytes.Equal(r.Value, rs[i].Value) || string(r.Key) != fmt.Sprint(i) || len(r.Headers) != 1 {
					t.Fatalf("record %d: offset %d key %q", i, r.Offset, r.Key)
				}
			}
		})
	}
}

// A batch larger than MaxBatchBytes is delivered in pieces through refetches
// from Next, with no record lost or repeated, in every codec.
func TestBuiltinCodecsStreamInPieces(t *testing.T) {
	for _, c := range codecCases() {
		t.Run(c.name, func(t *testing.T) {
			set := AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: c.id, Compress: c.compress, Records: bigRecs(3000, 400)})
			next, got := int64(0), 0
			for rounds := 0; next < 3000; rounds++ {
				if rounds > 100 {
					t.Fatal("no progress")
				}
				res, err := DecodeRecords(set, "t", 0, next, Limits{MaxBatchBytes: 64 << 10})
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range res.Records {
					if r.Offset != int64(got) {
						t.Fatalf("offset %d, want %d", r.Offset, got)
					}
					got++
				}
				next = res.Next
			}
			if got != 3000 {
				t.Fatalf("got %d records", got)
			}
		})
	}
}

// countingCodec wraps a built-in codec and counts readers opened and closed.
type countingCodec struct {
	inner          Codec
	opened, closed *atomic.Int64
}

type countingReader struct {
	io.Reader
	c      countingCodec
	closed bool
}

func (c countingCodec) NewReader(src []byte) (io.Reader, error) {
	r, err := c.inner.NewReader(src)
	if err != nil {
		return nil, err
	}
	c.opened.Add(1)
	return &countingReader{Reader: r, c: c}, nil
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.closed {
		panic("read after Close")
	}
	return r.Reader.Read(p)
}

func (r *countingReader) Close() error {
	if r.closed {
		panic("closed twice")
	}
	r.closed = true
	r.c.closed.Add(1)
	if c, ok := r.Reader.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// Every codec reader is closed once: at the end of its batch, when decoding
// stops mid-stream at MaxBatchBytes, and when the stream turns out corrupt.
func TestCodecReadersClosedEveryPath(t *testing.T) {
	for _, id := range []int8{CompressionGzip, CompressionSnappy, CompressionLZ4, CompressionZstd} {
		var opened, closed atomic.Int64
		RegisterCodec(id, countingCodec{inner: BuiltinCodec(id), opened: &opened, closed: &closed})
		compress := codectest.Compressor(id)
		var set []byte
		for b := 0; b < 3; b++ {
			set = AppendBatch(set, BatchSpec{BaseOffset: int64(b * 500), Compression: id, Compress: compress, Records: bigRecs(500, 200)})
		}
		// Whole set, then stopped inside the second batch.
		if _, err := DecodeRecordSet(set, "t", 0, 0); err != nil {
			t.Fatal(err)
		}
		if res, err := DecodeRecords(set, "t", 0, 0, Limits{MaxBatchBytes: 150 << 10}); err != nil || !res.Truncated {
			t.Fatalf("codec %d: %v truncated=%v", id, err, res.Truncated)
		}
		// A stream cut short: the batch is re-framed with a truncated records section.
		full := compress(appendRecords(bigRecs(200, 200)))
		bad := AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: id, Compress: func([]byte) []byte { return full[:len(full)/2] }, Records: bigRecs(200, 200)})
		if _, err := DecodeRecordSet(bad, "t", 0, 0); err == nil {
			t.Fatalf("codec %d: truncated stream decoded", id)
		}
		RegisterCodec(id, BuiltinCodec(id))
		if opened.Load() == 0 || opened.Load() != closed.Load() {
			t.Fatalf("codec %d: opened %d, closed %d", id, opened.Load(), closed.Load())
		}
	}
}

// appendRecords encodes records the way AppendBatch does before compressing.
func appendRecords(rs []BatchRecord) []byte {
	var raw []byte
	AppendBatch(nil, BatchSpec{Compression: CompressionSnappy, Records: rs, Compress: func(b []byte) []byte {
		raw = append([]byte(nil), b...)
		return b
	}})
	return raw
}

func TestZstdWindowOverCapIsCorrupt(t *testing.T) {
	// Large enough that the encoder keeps the window it was given (for small
	// inputs it shrinks the window to the content).
	rs := bigRecs(2000, 120)
	set := AppendBatch(nil, BatchSpec{Compression: CompressionZstd, Records: rs,
		Compress: func(b []byte) []byte { return codectest.ZstdStream(b, 64<<20) }})
	_, err := DecodeRecordSet(set, "t", 0, 0)
	var ke *kt.Error
	if !errors.As(err, &ke) || ke.Code != int16(CorruptMessage) {
		t.Fatalf("want CORRUPT_MESSAGE, got %v", err)
	}
	// At the cap it decodes.
	set = AppendBatch(nil, BatchSpec{Compression: CompressionZstd, Records: rs,
		Compress: func(b []byte) []byte { return codectest.ZstdStream(b, ZstdMaxWindow) }})
	if res, err := DecodeRecordSet(set, "t", 0, 0); err != nil || len(res.Records) != 2000 {
		t.Fatalf("at the cap: %v, %d records", err, len(res.Records))
	}
}

// A raw Snappy block declaring more output than Snappy can produce from its
// size is refused before the buffer is allocated.
func TestSnappyDeclaredLengthOverRatioIsCorrupt(t *testing.T) {
	bomb := []byte{0xff, 0xff, 0xff, 0xff, 0x0f, 0x00} // varint 4 GiB, then one byte
	set := AppendBatch(nil, BatchSpec{Compression: CompressionSnappy, Records: recs(1), Compress: func([]byte) []byte { return bomb }})
	_, err := DecodeRecordSet(set, "t", 0, 0)
	var ke *kt.Error
	if !errors.As(err, &ke) || ke.Code != int16(CorruptMessage) {
		t.Fatalf("want CORRUPT_MESSAGE, got %v", err)
	}
}

func TestUndefinedCodecIDs(t *testing.T) {
	for _, id := range []int8{5, 6, 7} {
		set := AppendBatch(nil, BatchSpec{Compression: id, Compress: func(b []byte) []byte { return b }, Records: recs(1)})
		if _, err := DecodeRecordSet(set, "t", 0, 0); !errors.Is(err, ErrUnsupportedCodec) {
			t.Fatalf("codec %d: want ErrUnsupportedCodec, got %v", id, err)
		}
	}
}

// Many goroutines decode every codec at once: pooled decoders never leak
// between streams (run with -race).
func TestBuiltinCodecsConcurrent(t *testing.T) {
	var sets [][]byte
	var want []int
	for _, c := range codecCases() {
		for n := 1; n <= 400; n *= 20 {
			sets = append(sets, AppendBatch(nil, BatchSpec{Compression: c.id, Compress: c.compress, Records: bigRecs(n, 500)}))
			want = append(want, n)
		}
	}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Go(func() {
			for round := 0; round < 20; round++ {
				i := (g*7 + round) % len(sets)
				res, err := DecodeRecords(sets[i], "t", 0, 0, Limits{MaxBatchBytes: int64(16<<10 + (g%3)*(64<<10))})
				if err != nil {
					t.Error(err)
					return
				}
				for j, r := range res.Records {
					v := bytes.Repeat([]byte(fmt.Sprintf("{\"n\":%d,\"pad\":\"", j)), 1+500/12)[:500]
					if r.Offset != int64(j) || !bytes.Equal(r.Value, v) {
						t.Errorf("set %d record %d wrong", i, j)
						return
					}
				}
				if !res.Truncated && len(res.Records) != want[i] {
					t.Errorf("set %d: %d records, want %d", i, len(res.Records), want[i])
				}
			}
		})
	}
	wg.Wait()
}
