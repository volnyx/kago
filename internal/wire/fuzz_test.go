package wire

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/volnyx/kago/internal/codectest"
)

// FuzzDecoder feeds arbitrary bytes to every response decoder. Any input must
// produce an error or a value, never a panic.
func FuzzDecoder(f *testing.F) {
	f.Add(enc(&MetadataResponse{Brokers: []MetadataBroker{{NodeID: 1, Host: "h", Port: 1}}}))
	f.Add(enc(&FetchResponse{Topics: []FetchResponseTopic{{Name: "t", Partitions: []FetchPartitionResponse{{Records: []byte{1}}}}}}))
	f.Add(enc(&JoinGroupResponse{Members: []JoinGroupMember{{MemberID: "a"}}}))
	f.Add([]byte{0, 0, 0, 0, 0x7f, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, b []byte) {
		for _, m := range []Message{
			&ApiVersionsResponse{}, &MetadataResponse{}, &FindCoordinatorResponse{}, &JoinGroupResponse{},
			&SyncGroupResponse{}, &HeartbeatResponse{}, &LeaveGroupResponse{}, &OffsetFetchResponse{},
			&OffsetCommitResponse{}, &ListOffsetsResponse{}, &FetchResponse{},
			&SaslHandshakeResponse{}, &SaslAuthenticateResponse{}, &SaslHandshakeRequest{}, &SaslAuthenticateRequest{},
			&FetchRequest{}, &JoinGroupRequest{}, &OffsetCommitRequest{}, &MetadataRequest{},
		} {
			d := NewDecoder(b)
			m.Decode(d)
		}
		DecodeSubscription(b)
		DecodeAssignment(b)
	})
}

// FuzzRecordSet feeds arbitrary bytes to the RecordBatch parser.
func FuzzRecordSet(f *testing.F) {
	f.Add(AppendBatch(nil, BatchSpec{BaseOffset: 0, Records: recs(3)}))
	f.Add(AppendBatch(nil, BatchSpec{BaseOffset: 0, Compression: CompressionGzip, Records: recs(3)}))
	f.Add(AppendBatch(nil, BatchSpec{BaseOffset: 0, Control: true, Records: recs(1)}))
	f.Fuzz(func(t *testing.T, b []byte) {
		res, err := DecodeRecordSet(b, "t", 0, 0)
		if err == nil && res.Next < 0 {
			t.Fatalf("negative next %d", res.Next)
		}
	})
}

// FuzzFlexible feeds arbitrary bytes to the flexible-encoding primitives: any
// input returns an error or a value, never a panic, and never a slice longer
// than the input.
func FuzzFlexible(f *testing.F) {
	e := NewEncoder(nil)
	e.CompactString("abc")
	e.CompactBytes([]byte{1, 2})
	e.CompactArrayLen(3)
	e.Tags([]TaggedField{{Tag: 1, Data: []byte{7}}})
	f.Add(e.Bytes())
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, b []byte) {
		d := NewDecoder(b)
		for i := 0; i < 8 && d.Err() == nil; i++ {
			switch i % 4 {
			case 0:
				if s := d.CompactNullableString(); s != nil && len(*s) > len(b) {
					t.Fatal("string longer than input")
				}
			case 1:
				if p := d.CompactBytes(); len(p) > len(b) {
					t.Fatal("bytes longer than input")
				}
			case 2:
				if n := d.CompactArrayLen(1); n > len(b) {
					t.Fatalf("array length %d from %d bytes", n, len(b))
				}
			case 3:
				if tags := d.Tags(); len(tags) > len(b) {
					t.Fatal("more tags than bytes")
				}
			}
		}
	})
}

// FuzzCodecs feeds arbitrary bytes to every built-in codec reader. Any input
// must end in an error or EOF, never a panic; output is read up to a bound
// because a valid stream may legitimately expand.
func FuzzCodecs(f *testing.F) {
	sample := appendRecords(bigRecs(20, 200))
	for _, id := range codectest.All {
		f.Add(codectest.Compress(id, sample))
	}
	f.Add(codectest.SnappyRaw(sample))
	f.Add(codectest.ZstdStream(sample, 64<<20))
	golden, _ := filepath.Glob(filepath.Join("testdata", "golden", "*.batch"))
	for _, file := range golden {
		if b, err := os.ReadFile(file); err == nil {
			f.Add(b)
		}
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		for _, id := range codectest.All {
			r, err := BuiltinCodec(id).NewReader(b)
			if err != nil {
				continue
			}
			io.Copy(io.Discard, io.LimitReader(r, 64<<20))
			r.(io.Closer).Close()
		}
		DecodeRecords(b, "t", 0, 0, Limits{MaxBatchBytes: 1 << 20})
	})
}
