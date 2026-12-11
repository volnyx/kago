package wire

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"
	"time"

	"github.com/volnyx/kago/internal/kt"
)

const (
	attrCompressionMask = 0x07
	attrLogAppendTime   = 0x08
	attrTransactional   = 0x10
	attrControl         = 0x20

	batchHeaderLen  = 61 // through recordCount
	batchLenOffset  = 8
	magicOffset     = 16
	crcOffset       = 17
	attrOffset      = 21
	minBatchLength  = batchHeaderLen - 12 // bytes after the batchLength field
	minRecordLength = 7
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// DecodeResult is the outcome of decoding one partition's record set.
type DecodeResult struct {
	Records  []kt.Record
	Epochs   []int32 // partition leader epoch of each record's batch, aligned with Records
	Next     int64   // next fetch position
	Retained int64   // bytes the records keep alive (for the memory budget)
	// Truncated reports that decoding stopped at a record boundary because
	// MaxBatchBytes of records were held; Next is the first record not
	// delivered, so the next Fetch continues inside the same batch.
	Truncated bool
}

// ErrRecordTooLarge is wrapped when one record is larger than the per-record
// limit (MaxBufferedBytes): it cannot be delivered within the memory ceiling.
var ErrRecordTooLarge = errors.New("wire: record larger than the memory limit")

// DefaultMaxBatchBytes is MaxBatchBytes when none is given.
const DefaultMaxBatchBytes = 32 << 20

// Limits bound what one decode call holds in memory.
type Limits struct {
	// MaxBatchBytes stops decoding at a record boundary once this many record
	// bytes are held (at least one record is always delivered). 0 = 32 MiB.
	MaxBatchBytes int64
	// MaxRecordBytes fails a single record larger than this with
	// ErrRecordTooLarge. 0 = no limit beyond the wire format's.
	MaxRecordBytes int64
}

// arenaChunk is the allocation unit for records decoded from a compressed
// stream: keys and values of many small records share one chunk.
const arenaChunk = 64 << 10

// DecodeRecordSet decodes a Fetch record set for one partition with the
// default limits.
func DecodeRecordSet(set []byte, topic string, partition int32, fetchOffset int64) (DecodeResult, error) {
	return DecodeRecords(set, topic, partition, fetchOffset, Limits{})
}

// recordSource yields the records section of one batch: the batch bytes
// themselves, or a decompression stream.
type recordSource interface {
	length() (int64, error)
	peek(n int) ([]byte, error)
	skip(n int64) error
	body(n int64) ([]byte, error)
}

type sliceSource struct{ b []byte }

func (s *sliceSource) length() (int64, error) {
	v, n := binary.Varint(s.b)
	if n <= 0 {
		return 0, errors.New("record length")
	}
	s.b = s.b[n:]
	return v, nil
}

func (s *sliceSource) peek(n int) ([]byte, error) {
	if n > len(s.b) {
		return nil, io.ErrUnexpectedEOF
	}
	return s.b[:n], nil
}

func (s *sliceSource) skip(n int64) error {
	if n > int64(len(s.b)) {
		return io.ErrUnexpectedEOF
	}
	s.b = s.b[n:]
	return nil
}

func (s *sliceSource) body(n int64) ([]byte, error) {
	if n > int64(len(s.b)) {
		return nil, io.ErrUnexpectedEOF
	}
	out := s.b[:n:n]
	s.b = s.b[n:]
	return out, nil
}

// streamSource reads records from a decompression stream. Bodies are copied
// into shared arena chunks; skipped records are read and discarded, never kept.
type streamSource struct {
	r        *bufio.Reader
	arena    []byte
	retained int64 // arena bytes allocated
	room     int64 // bytes the caller may still hold; a new chunk is no larger
}

func (s *streamSource) length() (int64, error) { return binary.ReadVarint(s.r) }
func (s *streamSource) peek(n int) ([]byte, error) {
	return s.r.Peek(n)
}
func (s *streamSource) skip(n int64) error {
	_, err := io.CopyN(io.Discard, s.r, n)
	return err
}

func (s *streamSource) body(n int64) ([]byte, error) {
	if int64(cap(s.arena)-len(s.arena)) < n {
		s.arena = make([]byte, 0, max(n, min(arenaChunk, s.room)))
		s.retained += int64(cap(s.arena))
	}
	l := len(s.arena)
	s.arena = s.arena[:l+int(n)]
	out := s.arena[l : l+int(n) : l+int(n)]
	if _, err := io.ReadFull(s.r, out); err != nil {
		return nil, err
	}
	return out, nil
}

// recordPrefix is the most a record's attributes, timestampDelta and
// offsetDelta can take: one byte and two 10-byte varints.
const recordPrefix = 21

// DecodeRecords decodes a Fetch record set for one partition. It returns the
// records at or after fetchOffset and the next fetch position, and stops
// quietly at a partial trailing batch. Compressed batches are decompressed as
// a stream, record by record: decoding stops at a record boundary once
// lim.MaxBatchBytes of records are held (Truncated, Next = the first record
// not delivered), and records below fetchOffset are read and discarded. CRC or
// framing failures return a *kt.Error with CORRUPT_MESSAGE; an unregistered
// codec wraps ErrUnsupportedCodec; one record over lim.MaxRecordBytes wraps
// ErrRecordTooLarge.
func DecodeRecords(set []byte, topic string, partition int32, fetchOffset int64, lim Limits) (DecodeResult, error) {
	maxBatch := lim.MaxBatchBytes
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchBytes
	}
	maxRecord := lim.MaxRecordBytes
	if maxRecord <= 0 {
		maxRecord = math.MaxInt32
	}
	res := DecodeResult{Next: fetchOffset}
	// Size the record slices once from the batch headers instead of growing
	// them by append. Bounded: the header counts are not trusted, and a
	// capped decode may stop long before the end of the set.
	if n := min(countRecords(set), 1<<14); n > 0 {
		res.Records = make([]kt.Record, 0, n)
		res.Epochs = make([]int32, 0, n)
	}
	var held int64 // record bytes delivered by this call
	// One stream state for all compressed batches of this call: they share the
	// arena (a small batch does not pin a whole chunk) and the bufio reader.
	var ss streamSource
	var counted int64 // ss.retained already added to res.Retained
	// The codec reader of the batch being decoded. It is closed when its batch
	// ends, decoding stops early or an error returns, so a codec can reuse
	// its decoders.
	var open io.Reader
	closeOpen := func() {
		if c, ok := open.(io.Closer); ok {
			c.Close()
		}
		open = nil
	}
	defer closeOpen()
	for len(set) >= 12 {
		base := int64(binary.BigEndian.Uint64(set[0:8]))
		blen := int32(binary.BigEndian.Uint32(set[batchLenOffset:12]))
		if blen < minBatchLength {
			if int(blen) >= 0 && 12+int(blen) > len(set) {
				break // partial and too short to judge
			}
			return res, ErrCorrupt(fmt.Sprintf("batch length %d", blen))
		}
		if 12+int64(blen) > int64(len(set)) {
			break // partial trailing batch: not an error
		}
		batch := set[:12+int(blen)]
		set = set[12+int(blen):]
		if magic := int8(batch[magicOffset]); magic != 2 {
			return res, ErrCorrupt(fmt.Sprintf("unsupported magic %d", magic))
		}
		if want, got := binary.BigEndian.Uint32(batch[crcOffset:attrOffset]), crc32.Checksum(batch[attrOffset:], castagnoli); want != got {
			return res, ErrCorrupt(fmt.Sprintf("crc mismatch at offset %d", base))
		}
		epoch := int32(binary.BigEndian.Uint32(batch[12:16]))
		attrs := int16(binary.BigEndian.Uint16(batch[21:23]))
		lastDelta := int32(binary.BigEndian.Uint32(batch[23:27]))
		baseTs := int64(binary.BigEndian.Uint64(batch[27:35]))
		maxTs := int64(binary.BigEndian.Uint64(batch[35:43]))
		count := int32(binary.BigEndian.Uint32(batch[57:61]))
		data := batch[batchHeaderLen:]
		if lastDelta < 0 {
			return res, ErrCorrupt("negative lastOffsetDelta")
		}
		end := base + int64(lastDelta) + 1
		if attrs&attrControl != 0 || end <= fetchOffset {
			if end > res.Next {
				res.Next = end
			}
			continue
		}
		// Offsets in a batch are distinct and within [base, base+lastDelta].
		if count < 0 || int64(count) > int64(lastDelta)+1 {
			return res, ErrCorrupt(fmt.Sprintf("record count %d", count))
		}
		tsType := kt.CreateTime
		if attrs&attrLogAppendTime != 0 {
			tsType = kt.LogAppendTime
		}
		var src recordSource
		var stream *streamSource
		if c := int8(attrs & attrCompressionMask); c != CompressionNone {
			codec, ok := lookupCodec(c)
			if !ok {
				return res, fmt.Errorf("%w %d", ErrUnsupportedCodec, c)
			}
			closeOpen()
			r, err := codec.NewReader(data)
			open = r
			if errors.Is(err, ErrUnsupportedCodec) {
				return res, err
			}
			if err != nil {
				return res, ErrCorrupt(fmt.Sprintf("decompress codec %d: %v", c, err))
			}
			if ss.r == nil {
				ss.r = bufio.NewReaderSize(r, 32<<10)
			} else {
				ss.r.Reset(r)
			}
			stream = &ss
			src = stream
		} else {
			if int64(count) > int64(len(data))/minRecordLength+1 {
				return res, ErrCorrupt(fmt.Sprintf("record count %d", count))
			}
			src = &sliceSource{b: data}
		}
		kept := 0
		var arena []kt.Header // one header allocation per run of records, not per record
		stopped := false
		for i := int32(0); i < count; i++ {
			l, err := src.length()
			if err != nil || l < 3 || l > math.MaxInt32 {
				return res, ErrCorrupt("record length")
			}
			pre, err := src.peek(int(min(l, recordPrefix)))
			if err != nil {
				return res, ErrCorrupt("record body")
			}
			pd := NewDecoder(pre)
			pd.Int8()
			pd.Varint()
			offDelta := pd.Varint()
			if pd.Err() != nil {
				return res, ErrCorrupt("record body")
			}
			off := base + offDelta
			if off < fetchOffset {
				if err := src.skip(l); err != nil {
					return res, ErrCorrupt("record body")
				}
				continue
			}
			// Streamed records live in arena chunks, so what this call keeps
			// alive is the chunks allocated, not just the record bytes.
			holding := held
			newChunk := false
			if stream != nil {
				holding = max(held, res.Retained+ss.retained-counted)
				newChunk = int64(cap(ss.arena)-len(ss.arena)) < l
			}
			if held > 0 && (held+l > maxBatch || newChunk && holding+l > maxBatch) {
				res.Next = max(res.Next, off)
				res.Truncated = true
				stopped = true
				break
			}
			if l > maxRecord {
				return res, fmt.Errorf("%w: %s-%d offset %d is %d bytes, limit %d", ErrRecordTooLarge, topic, partition, off, l, maxRecord)
			}
			ss.room = maxBatch - holding
			body, err := src.body(l)
			if err != nil {
				return res, ErrCorrupt("record body")
			}
			rd := NewDecoder(body)
			rd.Int8() // record attributes (unused)
			tsDelta := rd.Varint()
			rd.Varint() // offsetDelta, read above
			key := rd.VarBytes()
			val := rd.VarBytes()
			nh := rd.Varint()
			if rd.Err() != nil || nh < 0 || nh > int64(rd.Remaining())/2+1 {
				return res, ErrCorrupt("record header count")
			}
			var hs []kt.Header
			if nh > 0 {
				if cap(arena)-len(arena) < int(nh) {
					arena = make([]kt.Header, 0, max(int(nh)*4, 16))
				}
				hs = arena[len(arena) : len(arena)+int(nh) : len(arena)+int(nh)]
				arena = arena[:len(arena)+int(nh)]
				for j := range hs {
					hk := rd.VarBytes()
					hs[j] = kt.Header{Key: string(hk), Value: rd.VarBytes()}
				}
			}
			if rd.Err() != nil {
				return res, ErrCorrupt("record body")
			}
			ts := baseTs + tsDelta
			if tsType == kt.LogAppendTime {
				ts = maxTs
			}
			var when time.Time // -1 (NO_TIMESTAMP) stays the zero time, not 1969
			if baseTs >= 0 && ts >= 0 {
				when = time.UnixMilli(ts)
			}
			res.Records = append(res.Records, kt.Record{
				Topic: topic, Partition: partition, Offset: off,
				Key: key, Value: val, Headers: hs, Timestamp: when, TimestampType: tsType,
			})
			res.Epochs = append(res.Epochs, epoch)
			held += l
			kept++
		}
		if stream != nil {
			res.Retained += ss.retained - counted
			counted = ss.retained
			closeOpen()
		} else if kept > 0 {
			res.Retained += int64(len(batch)) // records alias the fetch buffer
		}
		if stopped {
			return res, nil
		}
		if end > res.Next {
			res.Next = end
		}
	}
	return res, nil
}

// BatchRecord is one record to encode.
type BatchRecord struct {
	OffsetDelta    int32
	TimestampDelta int64
	Key, Value     []byte
	Headers        []kt.Header
}

// BatchSpec describes a RecordBatch to encode (used by the fake broker and tests).
type BatchSpec struct {
	BaseOffset      int64
	LeaderEpoch     int32
	FirstTimestamp  int64
	Compression     int8
	Control         bool
	LogAppendTime   bool  // timestamp type LogAppendTime (attribute bit 3)
	LastOffsetDelta int32 // 0 = max record OffsetDelta
	Records         []BatchRecord
	// Compress encodes the records section; nil means the standard library's
	// gzip for CompressionGzip (tests stamp any codec ID with it).
	Compress func([]byte) []byte
}

// AppendBatch encodes a RecordBatch v2 onto dst.
func AppendBatch(dst []byte, s BatchSpec) []byte {
	var recs []byte
	maxDelta := int32(0)
	maxTsDelta := int64(0)
	for _, r := range s.Records {
		body := NewEncoder(nil)
		body.Int8(0)
		body.Varint(r.TimestampDelta)
		body.Varint(int64(r.OffsetDelta))
		body.VarBytes(r.Key)
		body.VarBytes(r.Value)
		body.Varint(int64(len(r.Headers)))
		for _, h := range r.Headers {
			body.VarBytes([]byte(h.Key))
			body.VarBytes(h.Value)
		}
		recs = binary.AppendVarint(recs, int64(body.Len()))
		recs = append(recs, body.Bytes()...)
		if r.OffsetDelta > maxDelta {
			maxDelta = r.OffsetDelta
		}
		if r.TimestampDelta > maxTsDelta {
			maxTsDelta = r.TimestampDelta
		}
	}
	if s.LastOffsetDelta > maxDelta {
		maxDelta = s.LastOffsetDelta
	}
	switch {
	case s.Compression != CompressionNone && s.Compress != nil:
		recs = s.Compress(recs)
	case s.Compression == CompressionGzip:
		var buf bytes.Buffer
		w := gzip.NewWriter(&buf)
		w.Write(recs)
		w.Close()
		recs = buf.Bytes()
	}
	attrs := int16(s.Compression) & attrCompressionMask
	if s.Control {
		attrs |= attrControl | attrTransactional
	}
	if s.LogAppendTime {
		attrs |= attrLogAppendTime
	}
	e := &Encoder{b: dst}
	e.Int64(s.BaseOffset)
	lenPos := e.Placeholder32()
	e.Int32(s.LeaderEpoch)
	e.Int8(2)
	crcPos := e.Placeholder32()
	e.Int16(attrs)
	e.Int32(maxDelta)
	e.Int64(s.FirstTimestamp)
	e.Int64(s.FirstTimestamp + maxTsDelta)
	e.Int64(-1) // producer ID
	e.Int16(-1) // producer epoch
	e.Int32(-1) // base sequence
	e.Int32(int32(len(s.Records)))
	e.Raw(recs)
	out := e.Bytes()
	binary.BigEndian.PutUint32(out[lenPos:], uint32(len(out)-lenPos-4))
	binary.BigEndian.PutUint32(out[crcPos:], crc32.Checksum(out[crcPos+4:], castagnoli))
	return out
}

// ---------- consumer protocol (subscription v1 / assignment v0) ----------

// Subscription is the "consumer" protocol metadata a member sends in
// JoinGroup. Version 1 adds the partitions the member owns, which
// cooperative rebalancing needs.
type Subscription struct {
	Version  int16
	Topics   []string
	UserData []byte
	Owned    map[string][]int32 // v1+
}

func (s Subscription) Encode() []byte {
	e := NewEncoder(nil)
	e.Int16(s.Version)
	e.ArrayLen(len(s.Topics))
	for _, t := range s.Topics {
		e.String(t)
	}
	e.BytesField(s.UserData)
	if s.Version >= 1 {
		encodeTopicPartitions(e, s.Owned)
	}
	return e.Bytes()
}

// DecodeSubscription reads a subscription of any version; fields past
// version 1 (generation, rack) are ignored.
func DecodeSubscription(b []byte) (Subscription, error) {
	d := NewDecoder(b)
	s := Subscription{Version: d.Int16()}
	n := Count(d.ArrayLen(2))
	s.Topics = make([]string, n)
	for i := range s.Topics {
		s.Topics[i] = d.String()
	}
	if d.Remaining() > 0 {
		s.UserData = d.BytesField()
	}
	if s.Version >= 1 && d.Remaining() > 0 {
		s.Owned = decodeTopicPartitions(d)
	}
	return s, d.Err()
}

func encodeTopicPartitions(e *Encoder, m map[string][]int32) {
	names := make([]string, 0, len(m))
	for t := range m {
		names = append(names, t)
	}
	sort.Strings(names)
	e.ArrayLen(len(names))
	for _, t := range names {
		e.String(t)
		encodeInt32s(e, m[t])
	}
}

func decodeTopicPartitions(d *Decoder) map[string][]int32 {
	out := map[string][]int32{}
	n := Count(d.ArrayLen(6))
	for i := 0; i < n; i++ {
		t := d.String()
		out[t] = append(out[t], decodeInt32s(d)...)
	}
	return out
}

// Assignment is the "consumer" protocol assignment a member receives in SyncGroup.
type Assignment struct {
	Version  int16
	Topics   map[string][]int32
	UserData []byte
}

func (a Assignment) Encode() []byte {
	e := NewEncoder(nil)
	e.Int16(a.Version)
	names := make([]string, 0, len(a.Topics))
	for t := range a.Topics {
		names = append(names, t)
	}
	sort.Strings(names)
	e.ArrayLen(len(names))
	for _, t := range names {
		e.String(t)
		encodeInt32s(e, a.Topics[t])
	}
	e.BytesField(a.UserData)
	return e.Bytes()
}

// DecodeAssignment reads the v0 prefix of any assignment version. An empty
// input is an empty assignment.
func DecodeAssignment(b []byte) (Assignment, error) {
	a := Assignment{Topics: map[string][]int32{}}
	if len(b) == 0 {
		return a, nil
	}
	d := NewDecoder(b)
	a.Version = d.Int16()
	n := Count(d.ArrayLen(6))
	for i := 0; i < n; i++ {
		t := d.String()
		a.Topics[t] = append(a.Topics[t], decodeInt32s(d)...)
	}
	if d.Remaining() > 0 {
		a.UserData = d.BytesField()
	}
	return a, d.Err()
}

// countRecords sums the record counts of the complete batches in set, capped
// so a corrupt header cannot force a huge allocation. (Compressed batches can
// hold more records than their bytes suggest, so the cap is a fixed one.)
func countRecords(set []byte) int {
	total, limit := 0, 1<<20
	for len(set) >= batchHeaderLen {
		blen := int(int32(binary.BigEndian.Uint32(set[batchLenOffset:12])))
		if blen < minBatchLength || 12+blen > len(set) {
			break
		}
		if c := int(int32(binary.BigEndian.Uint32(set[57:61]))); c > 0 {
			total += c
		}
		set = set[12+blen:]
	}
	if total > limit {
		total = limit
	}
	return total
}
