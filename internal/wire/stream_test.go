package wire

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"runtime"
	"testing"

	"github.com/volnyx/kago/internal/kt"
)

func sizedRecs(n, size int) []BatchRecord {
	out := make([]BatchRecord, n)
	for i := range out {
		v := bytes.Repeat([]byte{byte('a' + i%26)}, size)
		out[i] = BatchRecord{OffsetDelta: int32(i), Key: []byte(fmt.Sprint(i)), Value: v}
	}
	return out
}

// readInPieces decodes set the way the fetcher does: deliver, then refetch
// the same bytes from Next until the set is exhausted.
func readInPieces(t testing.TB, set []byte, from int64, lim Limits) (all []kt.Record, rounds int) {
	t.Helper()
	pos := from
	for rounds = 1; rounds < 100000; rounds++ {
		res, err := DecodeRecords(set, "t", 0, pos, lim)
		if err != nil {
			t.Fatalf("round %d at %d: %v", rounds, pos, err)
		}
		var held int64
		for _, r := range res.Records {
			held += int64(len(r.Key) + len(r.Value))
		}
		if len(res.Records) > 1 && held > lim.MaxBatchBytes {
			t.Fatalf("round %d held %d record bytes, limit %d", rounds, held, lim.MaxBatchBytes)
		}
		all = append(all, res.Records...)
		if !res.Truncated {
			return all, rounds
		}
		if res.Next <= pos {
			t.Fatalf("no progress at %d", pos)
		}
		pos = res.Next
	}
	t.Fatal("too many rounds")
	return nil, 0
}

func checkSequence(t testing.TB, got []kt.Record, from, n int64) {
	t.Helper()
	if int64(len(got)) != n {
		t.Fatalf("got %d records, want %d", len(got), n)
	}
	for i, r := range got {
		if r.Offset != from+int64(i) {
			t.Fatalf("record %d has offset %d, want %d (lost or repeated)", i, r.Offset, from+int64(i))
		}
	}
}

// A batch larger than MaxBatchBytes is delivered in pieces through refetches,
// with no record lost or repeated, compressed or not.
func TestStreamDeliversOversizedBatchInPieces(t *testing.T) {
	for _, c := range []int8{CompressionNone, CompressionGzip} {
		set := AppendBatch(nil, BatchSpec{BaseOffset: 100, Compression: c, Records: sizedRecs(500, 1000)})
		set = AppendBatch(set, BatchSpec{BaseOffset: 600, Compression: c, Records: sizedRecs(10, 1000)})
		got, rounds := readInPieces(t, set, 100, Limits{MaxBatchBytes: 20 << 10, MaxRecordBytes: 1 << 20})
		checkSequence(t, got, 100, 510)
		if rounds < 20 {
			t.Fatalf("codec %d: %d rounds; MaxBatchBytes not applied", c, rounds)
		}
		for i, r := range got {
			if want := byte('a' + (i%500)%26); i < 500 && r.Value[0] != want {
				t.Fatalf("codec %d: record %d value corrupted", c, i)
			}
		}
	}
}

// A refetch inside a compressed batch skips what was delivered without
// keeping it.
func TestStreamSkipsDeliveredWithoutRetaining(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: CompressionGzip, Records: sizedRecs(2000, 1000)})
	res, err := DecodeRecords(set, "t", 0, 1990, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	checkSequence(t, res.Records, 1990, 10)
	if res.Retained > 2*arenaChunk {
		t.Fatalf("retained %d bytes for 10 small records", res.Retained)
	}
	if res.Next != 2000 || res.Truncated {
		t.Fatalf("next %d truncated %v", res.Next, res.Truncated)
	}
}

// One record larger than MaxRecordBytes is the only error, and it names the
// offset and the limit.
func TestStreamRecordTooLarge(t *testing.T) {
	for _, c := range []int8{CompressionNone, CompressionGzip} {
		set := AppendBatch(nil, BatchSpec{BaseOffset: 7, Compression: c, Records: append(sizedRecs(2, 10), BatchRecord{OffsetDelta: 2, Value: make([]byte, 3<<20)})})
		res, err := DecodeRecords(set, "t", 0, 0, Limits{MaxBatchBytes: 1 << 20, MaxRecordBytes: 2 << 20})
		if err != nil || len(res.Records) != 2 {
			t.Fatalf("codec %d: the small records come first: %v %d", c, err, len(res.Records))
		}
		_, err = DecodeRecords(set, "t", 0, res.Next, Limits{MaxBatchBytes: 1 << 20, MaxRecordBytes: 2 << 20})
		if !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("codec %d: want ErrRecordTooLarge, got %v", c, err)
		}
		// One record above MaxBatchBytes but within the record limit is delivered alone.
		res, err = DecodeRecords(set, "t", 0, 9, Limits{MaxBatchBytes: 1 << 20, MaxRecordBytes: 4 << 20})
		if err != nil || len(res.Records) != 1 {
			t.Fatalf("codec %d: big record alone: %v", c, err)
		}
	}
}

// A decompression bomb stays within memory: a huge record fails before it is
// allocated, and many records are held MaxBatchBytes at a time.
func TestStreamBombStaysWithinMemory(t *testing.T) {
	big := AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: CompressionGzip, Records: []BatchRecord{{Value: make([]byte, 16<<20)}}})
	many := AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: CompressionGzip, Records: sizedRecs(64, 1<<20)})
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := DecodeRecords(big, "t", 0, 0, Limits{MaxBatchBytes: 1 << 20, MaxRecordBytes: 1 << 20}); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("want ErrRecordTooLarge, got %v", err)
	}
	res, err := DecodeRecords(many, "t", 0, 0, Limits{MaxBatchBytes: 3 << 20, MaxRecordBytes: 4 << 20})
	runtime.ReadMemStats(&after)
	if err != nil || !res.Truncated || len(res.Records) != 2 {
		t.Fatalf("many: %v truncated=%v n=%d", err, res.Truncated, len(res.Records))
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 16<<20 {
		t.Fatalf("decoding bombs allocated %d MiB", grew>>20)
	}
}

func TestDecodeTimestampType(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, FirstTimestamp: 1000, Records: recs(1)})
	res, err := DecodeRecordSet(set, "t", 0, 0)
	if err != nil || res.Records[0].TimestampType != kt.CreateTime {
		t.Fatalf("create time: %v %v", err, res.Records)
	}
	set[attrOffset+1] |= attrLogAppendTime
	fixCRC(set)
	res, err = DecodeRecordSet(set, "t", 0, 0)
	if err != nil || res.Records[0].TimestampType != kt.LogAppendTime {
		t.Fatalf("log append time: %v %v", err, res.Records)
	}
}

func fixCRC(b []byte) {
	sum := crcOf(b)
	b[crcOffset], b[crcOffset+1], b[crcOffset+2], b[crcOffset+3] = byte(sum>>24), byte(sum>>16), byte(sum>>8), byte(sum)
}

// FuzzStreamDecoder checks the streaming decoder two ways: arbitrary bytes
// with small limits never panic or go backwards, and a valid batch read in
// pieces under any MaxBatchBytes yields exactly the records of one full read.
func FuzzStreamDecoder(f *testing.F) {
	f.Add([]byte("abcdefgh"), uint16(5), uint16(16), true)
	f.Add(AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: CompressionGzip, Records: recs(3)}), uint16(1), uint16(3), false)
	f.Fuzz(func(t *testing.T, data []byte, maxBatch, n uint16, gz bool) {
		lim := Limits{MaxBatchBytes: int64(maxBatch%4096) + 1, MaxRecordBytes: 1 << 16}
		if res, err := DecodeRecords(data, "t", 0, 0, lim); err == nil && (res.Next < 0 || (res.Truncated && len(res.Records) == 0)) {
			t.Fatalf("next %d truncated %v with %d records", res.Next, res.Truncated, len(res.Records))
		}
		count := int(n%200) + 1
		rs := make([]BatchRecord, count)
		for i := range rs {
			lo := (i * 7) % (len(data) + 1)
			hi := min(len(data), lo+i%13)
			rs[i] = BatchRecord{OffsetDelta: int32(i), Value: data[lo:hi], Key: []byte{byte(i)}}
		}
		c := CompressionNone
		if gz {
			c = CompressionGzip
		}
		set := AppendBatch(nil, BatchSpec{BaseOffset: 5, Compression: c, Records: rs})
		got, _ := readInPieces(t, set, 0, lim)
		whole, err := DecodeRecords(set, "t", 0, 0, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		checkSequence(t, got, 5, int64(count))
		for i := range got {
			if !bytes.Equal(got[i].Value, whole.Records[i].Value) || !bytes.Equal(got[i].Key, whole.Records[i].Key) {
				t.Fatalf("record %d differs between piecewise and whole decode", i)
			}
		}
	})
}

func crcOf(b []byte) uint32 { return crc32.Checksum(b[attrOffset:], castagnoli) }
