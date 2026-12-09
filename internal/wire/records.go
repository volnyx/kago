package wire

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/volnyx/kago/internal/kt"
)

// Compression codec IDs (RecordBatch attribute bits 0-2).
const (
	CompressionNone   int8 = 0
	CompressionGzip   int8 = 1
	CompressionSnappy int8 = 2
	CompressionLZ4    int8 = 3
	CompressionZstd   int8 = 4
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

// Codec decompresses one RecordBatch records section.
type Codec interface {
	Decompress(src []byte) ([]byte, error)
}

// ErrUnsupportedCodec is wrapped when a batch uses a codec that is not registered.
var ErrUnsupportedCodec = fmt.Errorf("wire: unsupported compression codec")

var (
	codecMu sync.RWMutex
	codecs  = map[int8]Codec{CompressionGzip: gzipCodec{}}
)

// RegisterCodec installs a decompressor for a codec ID (e.g. LZ4 = 3, Zstd = 4).
func RegisterCodec(id int8, c Codec) {
	codecMu.Lock()
	defer codecMu.Unlock()
	codecs[id] = c
}

func lookupCodec(id int8) (Codec, bool) {
	codecMu.RLock()
	defer codecMu.RUnlock()
	c, ok := codecs[id]
	return c, ok
}

type gzipCodec struct{}

// maxDecompressed bounds a single decompressed records section.
const maxDecompressed = 256 << 20

func (gzipCodec) Decompress(src []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(io.LimitReader(r, maxDecompressed))
}

// DecodeResult is the outcome of decoding one partition's record set.
type DecodeResult struct {
	Records  []kt.Record
	Next     int64 // next fetch position
	Retained int64 // bytes the records keep alive (for the memory budget)
}

// DecodeRecordSet decodes a Fetch record set for one partition. It returns
// records at or after fetchOffset, the next fetch position, and stops quietly
// at a partial trailing batch. CRC or framing failures return a *kt.Error with
// CORRUPT_MESSAGE; an unregistered codec wraps ErrUnsupportedCodec.
func DecodeRecordSet(set []byte, topic string, partition int32, fetchOffset int64) (DecodeResult, error) {
	res := DecodeResult{Next: fetchOffset}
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
		if c := int8(attrs & attrCompressionMask); c != CompressionNone {
			codec, ok := lookupCodec(c)
			if !ok {
				return res, fmt.Errorf("%w %d", ErrUnsupportedCodec, c)
			}
			out, err := codec.Decompress(data)
			if err != nil {
				return res, ErrCorrupt(fmt.Sprintf("decompress codec %d: %v", c, err))
			}
			data = out
			res.Retained += int64(len(out))
		} else {
			res.Retained += int64(len(batch))
		}
		if count < 0 || int64(count) > int64(len(data))/minRecordLength+1 {
			return res, ErrCorrupt(fmt.Sprintf("record count %d", count))
		}
		res.Records = slices.Grow(res.Records, int(count))
		var arena []kt.Header // one header allocation per batch, not per record
		d := NewDecoder(data)
		for i := int32(0); i < count; i++ {
			l := d.Varint()
			if d.Err() != nil || l < 0 || l > int64(d.Remaining()) {
				return res, ErrCorrupt("record length")
			}
			rd := NewDecoder(d.b[d.off : d.off+int(l)])
			d.Skip(int(l))
			rd.Int8() // record attributes (unused)
			tsDelta := rd.Varint()
			offDelta := rd.Varint()
			key := rd.VarBytes()
			val := rd.VarBytes()
			nh := rd.Varint()
			if rd.Err() != nil || nh < 0 || nh > int64(rd.Remaining())/2+1 {
				return res, ErrCorrupt("record header count")
			}
			var hs []kt.Header
			if nh > 0 {
				if cap(arena)-len(arena) < int(nh) {
					arena = make([]kt.Header, 0, max(int(nh)*int(count-i), 16))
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
			off := base + offDelta
			if off < fetchOffset {
				continue
			}
			ts := baseTs + tsDelta
			if attrs&attrLogAppendTime != 0 {
				ts = maxTs
			}
			res.Records = append(res.Records, kt.Record{
				Topic: topic, Partition: partition, Offset: off,
				Key: key, Value: val, Headers: hs, Timestamp: time.UnixMilli(ts),
			})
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
	LastOffsetDelta int32 // 0 = max record OffsetDelta
	Records         []BatchRecord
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
	if s.Compression == CompressionGzip {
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

// ---------- consumer protocol (subscription / assignment v0) ----------

// Subscription is the "consumer" protocol metadata a member sends in JoinGroup.
type Subscription struct {
	Version  int16
	Topics   []string
	UserData []byte
}

func (s Subscription) Encode() []byte {
	e := NewEncoder(nil)
	e.Int16(s.Version)
	e.ArrayLen(len(s.Topics))
	for _, t := range s.Topics {
		e.String(t)
	}
	e.BytesField(s.UserData)
	return e.Bytes()
}

// DecodeSubscription reads the v0 prefix of any subscription version.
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
	return s, d.Err()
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
