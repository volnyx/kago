package wire

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"reflect"
	"runtime"
	"testing"

	"github.com/volnyx/kago/internal/kt"
)

// golden builds expected bytes independently of Encoder, straight from the
// protocol guide's field layouts.
type golden struct{ b []byte }

func (g *golden) i8(v int8)   { g.b = append(g.b, byte(v)) }
func (g *golden) i16(v int16) { g.b = binary.BigEndian.AppendUint16(g.b, uint16(v)) }
func (g *golden) i32(v int32) { g.b = binary.BigEndian.AppendUint32(g.b, uint32(v)) }
func (g *golden) i64(v int64) { g.b = binary.BigEndian.AppendUint64(g.b, uint64(v)) }
func (g *golden) str(s string) {
	g.i16(int16(len(s)))
	g.b = append(g.b, s...)
}
func (g *golden) null() { g.i16(-1) }

func enc(m Message) []byte {
	e := NewEncoder(nil)
	m.Encode(e)
	return e.Bytes()
}

func TestGoldenRequests(t *testing.T) {
	inst := "inst"
	cases := []struct {
		name string
		req  Request
		want func(g *golden)
	}{
		{"ApiVersions", &ApiVersionsRequest{}, func(g *golden) {}},
		{"SaslHandshake", &SaslHandshakeRequest{Mechanism: "SCRAM-SHA-512"}, func(g *golden) { g.str("SCRAM-SHA-512") }},
		{"SaslAuthenticate", &SaslAuthenticateRequest{AuthBytes: []byte("n,,n=u,r=x")}, func(g *golden) {
			g.i32(10)
			g.b = append(g.b, "n,,n=u,r=x"...)
		}},
		{"Metadata", &MetadataRequest{Topics: []string{"orders"}}, func(g *golden) {
			g.i32(1)
			g.str("orders")
			g.i8(0)
		}},
		{"MetadataAll", &MetadataRequest{}, func(g *golden) { g.i32(-1); g.i8(0) }},
		{"FindCoordinator", &FindCoordinatorRequest{CoordinatorKey: "billing"}, func(g *golden) { g.str("billing"); g.i8(0) }},
		{"JoinGroup", &JoinGroupRequest{GroupID: "g", SessionTimeoutMs: 45000, RebalanceTimeoutMs: 300000, MemberID: "", ProtocolType: "consumer",
			Protocols: []JoinGroupProtocol{{Name: "range", Metadata: []byte{0, 0}}}}, func(g *golden) {
			g.str("g")
			g.i32(45000)
			g.i32(300000)
			g.str("")
			g.null()
			g.str("consumer")
			g.i32(1)
			g.str("range")
			g.i32(2)
			g.b = append(g.b, 0, 0)
		}},
		{"SyncGroup", &SyncGroupRequest{GroupID: "g", GenerationID: 3, MemberID: "m", GroupInstanceID: &inst,
			Assignments: []SyncGroupAssignment{{MemberID: "m", Assignment: []byte{9}}}}, func(g *golden) {
			g.str("g")
			g.i32(3)
			g.str("m")
			g.str("inst")
			g.i32(1)
			g.str("m")
			g.i32(1)
			g.b = append(g.b, 9)
		}},
		{"Heartbeat", &HeartbeatRequest{GroupID: "g", GenerationID: 7, MemberID: "m"}, func(g *golden) {
			g.str("g")
			g.i32(7)
			g.str("m")
			g.null()
		}},
		{"LeaveGroup", &LeaveGroupRequest{GroupID: "g", Members: []LeaveGroupMember{{MemberID: "m"}}}, func(g *golden) {
			g.str("g")
			g.i32(1)
			g.str("m")
			g.null()
		}},
		{"OffsetFetch", &OffsetFetchRequest{GroupID: "g", Topics: []OffsetFetchTopic{{Name: "t", Partitions: []int32{0, 1}}}}, func(g *golden) {
			g.str("g")
			g.i32(1)
			g.str("t")
			g.i32(2)
			g.i32(0)
			g.i32(1)
		}},
		{"OffsetCommit", &OffsetCommitRequest{GroupID: "g", GenerationID: 2, MemberID: "m",
			Topics: []OffsetCommitTopic{{Name: "t", Partitions: []OffsetCommitPartition{{Partition: 1, Offset: 42, LeaderEpoch: -1}}}}}, func(g *golden) {
			g.str("g")
			g.i32(2)
			g.str("m")
			g.null()
			g.i32(1)
			g.str("t")
			g.i32(1)
			g.i32(1)
			g.i64(42)
			g.i32(-1)
			g.null()
		}},
		{"ListOffsets", &ListOffsetsRequest{ReplicaID: -1, Topics: []ListOffsetsTopic{{Name: "t", Partitions: []ListOffsetsPartition{{Partition: 0, CurrentLeaderEpoch: 5, Timestamp: TimestampEarliest}}}}}, func(g *golden) {
			g.i32(-1)
			g.i8(0)
			g.i32(1)
			g.str("t")
			g.i32(1)
			g.i32(0)
			g.i32(5)
			g.i64(-2)
		}},
		{"Fetch", &FetchRequest{ReplicaID: -1, MaxWaitMs: 500, MinBytes: 1, MaxBytes: 1 << 20, SessionEpoch: -1,
			Topics: []FetchTopic{{Name: "t", Partitions: []FetchPartition{{Partition: 2, CurrentLeaderEpoch: 4, FetchOffset: 100, LogStartOffset: -1, PartitionMaxBytes: 1024}}}}}, func(g *golden) {
			g.i32(-1)
			g.i32(500)
			g.i32(1)
			g.i32(1 << 20)
			g.i8(0)
			g.i32(0)
			g.i32(-1)
			g.i32(1)
			g.str("t")
			g.i32(1)
			g.i32(2)
			g.i32(4)
			g.i64(100)
			g.i64(-1)
			g.i32(1024)
			g.i32(0)
			g.str("")
		}},
	}
	seen := map[int16]bool{}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := &golden{}
			c.want(g)
			got := enc(c.req)
			if !bytes.Equal(got, g.b) {
				t.Fatalf("encode mismatch\n got %s\nwant %s", hex.EncodeToString(got), hex.EncodeToString(g.b))
			}
			// decode back into a fresh struct and re-encode
			r2 := NewRequest(c.req.Key())
			d := NewDecoder(got)
			r2.Decode(d)
			if d.Err() != nil || d.Remaining() != 0 {
				t.Fatalf("decode: err=%v remaining=%d", d.Err(), d.Remaining())
			}
			if !bytes.Equal(enc(r2), got) {
				t.Fatalf("request round trip changed bytes")
			}
			if r2.Version() != Pins[c.req.Key()] {
				t.Fatalf("version %d, pin %d", r2.Version(), Pins[c.req.Key()])
			}
		})
		seen[c.req.Key()] = true
	}
	if len(seen) != 13 || len(Pins) != 13 {
		t.Fatalf("golden tests cover %d APIs, %d pinned; want 13", len(seen), len(Pins))
	}
}

func TestRequestFrame(t *testing.T) {
	e := NewEncoder(nil)
	AppendRequestFrame(e, 9, "kago", &HeartbeatRequest{GroupID: "g", GenerationID: 1, MemberID: "m"})
	g := &golden{}
	g.i32(0) // patched below
	g.i16(KeyHeartbeat)
	g.i16(3)
	g.i32(9)
	g.str("kago")
	g.str("g")
	g.i32(1)
	g.str("m")
	g.null()
	binary.BigEndian.PutUint32(g.b, uint32(len(g.b)-4))
	if !bytes.Equal(e.Bytes(), g.b) {
		t.Fatalf("frame\n got %x\nwant %x", e.Bytes(), g.b)
	}
	d := NewDecoder(e.Bytes()[4:])
	h := DecodeRequestHeader(d)
	if h.Key != KeyHeartbeat || h.Version != 3 || h.CorrID != 9 || *h.ClientID != "kago" {
		t.Fatalf("header %+v", h)
	}
}

func TestResponseRoundTrips(t *testing.T) {
	rack := "r1"
	msg := "m"
	cases := []Message{
		&ApiVersionsResponse{APIs: []ApiVersionRange{{Key: 1, Min: 4, Max: 11}}, ThrottleTime: 3},
		&MetadataResponse{ThrottleTime: 1, Brokers: []MetadataBroker{{NodeID: 1, Host: "h", Port: 9092, Rack: &rack}}, ControllerID: 1,
			Topics: []MetadataTopic{{Name: "t", Partitions: []MetadataPartition{{Partition: 0, Leader: 1, LeaderEpoch: 3, Replicas: []int32{1, 2}, ISR: []int32{1}, OfflineReplicas: []int32{}}}}}},
		&FindCoordinatorResponse{ErrorCode: CoordinatorNotAvailable, ErrorMessage: &msg, NodeID: 2, Host: "h", Port: 1},
		&JoinGroupResponse{GenerationID: 4, ProtocolName: "range", Leader: "a", MemberID: "a", Members: []JoinGroupMember{{MemberID: "a", Metadata: []byte{1}}}},
		&SyncGroupResponse{ErrorCode: RebalanceInProgress, Assignment: []byte{1, 2}},
		&HeartbeatResponse{ThrottleTime: 5, ErrorCode: IllegalGeneration},
		&LeaveGroupResponse{Members: []LeaveGroupMemberResponse{{MemberID: "a", ErrorCode: UnknownMemberID}}},
		&OffsetFetchResponse{Topics: []OffsetFetchResponseTopic{{Name: "t", Partitions: []OffsetFetchPartition{{Partition: 0, Offset: 7, LeaderEpoch: -1}}}}},
		&OffsetCommitResponse{Topics: []OffsetCommitResponseTopic{{Name: "t", Partitions: []OffsetCommitPartitionResponse{{Partition: 0, ErrorCode: IllegalGeneration}}}}},
		&ListOffsetsResponse{Topics: []ListOffsetsResponseTopic{{Name: "t", Partitions: []ListOffsetsPartitionResponse{{Partition: 0, Timestamp: -1, Offset: 10, LeaderEpoch: 2}}}}},
		&SaslHandshakeResponse{ErrorCode: UnsupportedSaslMechanism, Mechanisms: []string{"PLAIN", "SCRAM-SHA-512"}},
		&SaslAuthenticateResponse{ErrorCode: SaslAuthenticationFailed, ErrorMessage: &msg, AuthBytes: []byte("v=x"), SessionLifetimeMs: 3600000},
		&SaslAuthenticateResponse{AuthBytes: []byte{}},
		&FetchResponse{ThrottleTime: 100, Topics: []FetchResponseTopic{{Name: "t", Partitions: []FetchPartitionResponse{{Partition: 0, HighWatermark: 10, Aborted: []AbortedTransaction{{1, 2}}, PreferredReadReplica: -1, Records: []byte{1, 2, 3}}}}}},
	}
	for _, m := range cases {
		b := enc(m)
		m2 := reflect.New(reflect.TypeOf(m).Elem()).Interface().(Message)
		d := NewDecoder(b)
		m2.Decode(d)
		if d.Err() != nil || d.Remaining() != 0 {
			t.Fatalf("%T: err=%v rem=%d", m, d.Err(), d.Remaining())
		}
		if !reflect.DeepEqual(m, m2) {
			t.Fatalf("%T round trip:\n got %+v\nwant %+v", m, m2, m)
		}
	}
}

func TestDecoderStickyError(t *testing.T) {
	d := NewDecoder([]byte{0, 1})
	if d.Int32() != 0 || d.Err() == nil {
		t.Fatal("expected short error")
	}
	if d.Int8() != 0 || d.String() != "" {
		t.Fatal("reads after error must return zero values")
	}
}

func TestArrayLenRejectsHugeCount(t *testing.T) {
	// A response claiming 2^31-1 brokers in an 8-byte buffer must fail before allocating.
	b := []byte{0, 0, 0, 0, 0x7f, 0xff, 0xff, 0xff}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var r MetadataResponse
	d := NewDecoder(b)
	r.Decode(d)
	runtime.ReadMemStats(&after)
	if d.Err() == nil {
		t.Fatal("expected error")
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("allocated %d bytes for an 8-byte input", grew)
	}
}

// ---------- record batches ----------

func recs(n int) []BatchRecord {
	out := make([]BatchRecord, n)
	for i := range out {
		out[i] = BatchRecord{OffsetDelta: int32(i), TimestampDelta: int64(i), Key: []byte{byte('k')}, Value: []byte{byte(i)},
			Headers: []kt.Header{{Key: "h", Value: []byte("v")}}}
	}
	return out
}

func TestDecodeRecordSetBasic(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 10, FirstTimestamp: 1000, Records: recs(3)})
	set = AppendBatch(set, BatchSpec{BaseOffset: 13, FirstTimestamp: 2000, Records: recs(2)})
	res, err := DecodeRecordSet(set, "t", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Records) != 5 || res.Next != 15 {
		t.Fatalf("got %d records next %d", len(res.Records), res.Next)
	}
	r := res.Records[4]
	if r.Offset != 14 || r.Value[0] != 1 || r.Timestamp.UnixMilli() != 2001 || r.Headers[0].Key != "h" || r.Topic != "t" {
		t.Fatalf("record %+v", r)
	}
}

func TestDecodeRecordSetSkipsBelowFetchOffset(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 10, Records: recs(5)})
	res, err := DecodeRecordSet(set, "t", 0, 12)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Records) != 3 || res.Records[0].Offset != 12 || res.Next != 15 {
		t.Fatalf("got %v next %d", len(res.Records), res.Next)
	}
}

func TestDecodeRecordSetPartialTrailing(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, Records: recs(2)})
	full := AppendBatch(nil, BatchSpec{BaseOffset: 2, Records: recs(2)})
	for cut := 1; cut < len(full); cut++ {
		res, err := DecodeRecordSet(append(append([]byte{}, set...), full[:cut]...), "t", 0, 0)
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if len(res.Records) != 2 || res.Next != 2 {
			t.Fatalf("cut %d: %d records next %d", cut, len(res.Records), res.Next)
		}
	}
}

func TestDecodeRecordSetCRC(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, Records: recs(2)})
	set[len(set)-1] ^= 0xff
	_, err := DecodeRecordSet(set, "t", 0, 0)
	var ke *kt.Error
	if !errors.As(err, &ke) || ke.Code != int16(CorruptMessage) {
		t.Fatalf("want CORRUPT_MESSAGE, got %v", err)
	}
}

func TestDecodeRecordSetControlAndCompacted(t *testing.T) {
	// compacted batch: offsets 0, 3, 7 survive; lastOffsetDelta 9
	comp := []BatchRecord{{OffsetDelta: 0, Value: []byte("a")}, {OffsetDelta: 3, Value: []byte("b")}, {OffsetDelta: 7, Value: []byte("c")}}
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, LastOffsetDelta: 9, Records: comp})
	set = AppendBatch(set, BatchSpec{BaseOffset: 10, Control: true, Records: []BatchRecord{{Key: []byte{0, 0, 0, 0}}}})
	set = AppendBatch(set, BatchSpec{BaseOffset: 11, Records: recs(1)})
	res, err := DecodeRecordSet(set, "t", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var offs []int64
	for _, r := range res.Records {
		offs = append(offs, r.Offset)
	}
	if !reflect.DeepEqual(offs, []int64{0, 3, 7, 11}) || res.Next != 12 {
		t.Fatalf("offsets %v next %d", offs, res.Next)
	}
	// only a control batch: position still advances
	res, _ = DecodeRecordSet(AppendBatch(nil, BatchSpec{BaseOffset: 10, Control: true, Records: []BatchRecord{{}}}), "t", 0, 10)
	if len(res.Records) != 0 || res.Next != 11 {
		t.Fatalf("control only: %d next %d", len(res.Records), res.Next)
	}
}

func TestDecodeRecordSetGzip(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 5, Compression: CompressionGzip, Records: recs(50)})
	res, err := DecodeRecordSet(set, "t", 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Records) != 50 || res.Next != 55 || res.Records[49].Offset != 54 {
		t.Fatalf("got %d next %d", len(res.Records), res.Next)
	}
}

func TestDecodeRecordSetUnsupportedCodecAndMagic(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, Records: recs(1)})
	lz := append([]byte{}, set...)
	lz[attrOffset+1] |= 5 // a codec ID Kafka does not define
	binary.BigEndian.PutUint32(lz[crcOffset:], crc32.Checksum(lz[attrOffset:], castagnoli))
	if _, err := DecodeRecordSet(lz, "t", 0, 0); !errors.Is(err, ErrUnsupportedCodec) {
		t.Fatalf("want ErrUnsupportedCodec, got %v", err)
	}
	RegisterCodec(5, identityCodec{})
	defer RegisterCodec(5, nil)
	if res, err := DecodeRecordSet(lz, "t", 0, 0); err != nil || len(res.Records) != 1 {
		t.Fatalf("registered codec: %v %d", err, len(res.Records))
	}
	old := append([]byte{}, set...)
	old[magicOffset] = 1
	if _, err := DecodeRecordSet(old, "t", 0, 0); err == nil {
		t.Fatal("magic v1 must be rejected")
	}
}

type identityCodec struct{}

func (identityCodec) NewReader(b []byte) (io.Reader, error) { return bytes.NewReader(b), nil }

func TestConsumerProtocol(t *testing.T) {
	s := Subscription{Topics: []string{"a", "b"}}
	s2, err := DecodeSubscription(s.Encode())
	if err != nil || !reflect.DeepEqual(s2.Topics, s.Topics) {
		t.Fatalf("subscription %v %v", s2, err)
	}
	a := Assignment{Topics: map[string][]int32{"a": {0, 2}, "b": {1}}}
	a2, err := DecodeAssignment(a.Encode())
	if err != nil || !reflect.DeepEqual(a2.Topics, a.Topics) {
		t.Fatalf("assignment %v %v", a2, err)
	}
	if e, err := DecodeAssignment(nil); err != nil || len(e.Topics) != 0 {
		t.Fatal("empty assignment")
	}
}

func TestErrorClasses(t *testing.T) {
	want := map[ErrorCode]Class{
		NotLeaderOrFollower: ClassRouting, LeaderNotAvailable: ClassRouting, UnknownTopicOrPartition: ClassRouting,
		FencedLeaderEpoch: ClassRouting, UnknownLeaderEpoch: ClassRouting, OffsetOutOfRange: ClassOffset,
		CoordinatorNotAvailable: ClassCoordinator, NotCoordinator: ClassCoordinator, CoordinatorLoadInProgress: ClassCoordinator,
		RebalanceInProgress: ClassMembership, IllegalGeneration: ClassMembership, UnknownMemberID: ClassMembership, MemberIDRequired: ClassMembership,
		TopicAuthorizationFailed: ClassFatal, GroupAuthorizationFailed: ClassFatal, InvalidGroupID: ClassFatal, UnsupportedVersion: ClassFatal, CorruptMessage: ClassFatal,
		SaslAuthenticationFailed: ClassFatal, UnsupportedSaslMechanism: ClassFatal, IllegalSaslState: ClassFatal,
	}
	for c, cl := range want {
		if c.Class() != cl {
			t.Errorf("%v class %v want %v", c, c.Class(), cl)
		}
	}
	var ke *kt.Error
	if err := Fatal(GroupAuthorizationFailed, "JoinGroup", ""); !errors.As(err, &ke) || !errors.Is(err, &kt.Error{Code: 30}) {
		t.Fatal("fatal error must be *kt.Error matching by code")
	}
}

func TestFlexiblePrimitivesRoundTrip(t *testing.T) {
	str := "hello"
	e := NewEncoder(nil)
	e.Uvarint(300)
	e.CompactString("")
	e.CompactString(str)
	e.CompactNullableString(nil)
	e.CompactNullableString(&str)
	e.CompactBytes(nil)
	e.CompactBytes([]byte{})
	e.CompactBytes([]byte{1, 2, 3})
	e.CompactArrayLen(-1)
	e.CompactArrayLen(2)
	e.Tags(nil)
	e.Tags([]TaggedField{{Tag: 0, Data: []byte{9}}, {Tag: 5, Data: nil}})
	// Spot-check the encoding itself: 300 = 0xac 0x02; "" = 0x01; "hello" = 0x06 h e l l o.
	if b := e.Bytes(); !bytes.Equal(b[:9], []byte{0xac, 0x02, 0x01, 0x06, 'h', 'e', 'l', 'l', 'o'}) {
		t.Fatalf("encoding %x", b[:9])
	}
	d := NewDecoder(e.Bytes())
	if d.Uvarint() != 300 || d.CompactString() != "" || d.CompactString() != str {
		t.Fatal("uvarint / compact string")
	}
	if d.CompactNullableString() != nil || *d.CompactNullableString() != str {
		t.Fatal("compact nullable string")
	}
	if d.CompactBytes() != nil || !bytes.Equal(d.CompactBytes(), []byte{}) || !bytes.Equal(d.CompactBytes(), []byte{1, 2, 3}) {
		t.Fatal("compact bytes")
	}
	if d.CompactArrayLen(1) != -1 || d.CompactArrayLen(0) != 2 {
		t.Fatal("compact array length")
	}
	if tags := d.Tags(); tags != nil {
		t.Fatalf("empty tag section: %v", tags)
	}
	tags := d.Tags()
	if len(tags) != 2 || tags[0].Tag != 0 || !bytes.Equal(tags[0].Data, []byte{9}) || tags[1].Tag != 5 || len(tags[1].Data) != 0 {
		t.Fatalf("tags %v", tags)
	}
	if d.Err() != nil || d.Remaining() != 0 {
		t.Fatalf("err %v remaining %d", d.Err(), d.Remaining())
	}
}

func TestFlexiblePrimitivesRejectBadInput(t *testing.T) {
	for name, b := range map[string][]byte{
		"compact length past the buffer": {0x10, 'a'},
		"array count past the buffer":    {0xff, 0xff, 0xff, 0x7f},
		"truncated uvarint":              {0x80},
		"tags out of order":              {0x02, 0x05, 0x00, 0x03, 0x00},
		"duplicate tag":                  {0x02, 0x01, 0x00, 0x01, 0x00},
		"tag data past the buffer":       {0x01, 0x00, 0x09, 0x01},
		"tag count past the buffer":      {0x7f},
	} {
		d := NewDecoder(b)
		switch name {
		case "array count past the buffer":
			d.CompactArrayLen(4)
		case "compact length past the buffer":
			d.CompactBytes()
		case "truncated uvarint":
			d.Uvarint()
		default:
			d.Tags()
		}
		if d.Err() == nil {
			t.Errorf("%s: accepted %x", name, b)
		}
	}
	if d := NewDecoder([]byte{0x00}); d.CompactString() != "" || d.Err() == nil {
		t.Error("a null non-nullable compact string must fail")
	}
}

// A batch without timestamps (-1, NO_TIMESTAMP) decodes to the zero time.
func TestDecodeNoTimestampIsZeroTime(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, FirstTimestamp: -1, Records: []BatchRecord{{OffsetDelta: 0, Value: []byte("v")}}})
	res, err := DecodeRecordSet(set, "t", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Records) != 1 || !res.Records[0].Timestamp.IsZero() {
		t.Fatalf("want zero time, got %v", res.Records[0].Timestamp)
	}
}

// Each record carries the leader epoch of its batch.
func TestDecodeRecordEpochs(t *testing.T) {
	set := AppendBatch(nil, BatchSpec{BaseOffset: 0, LeaderEpoch: 3, Records: recs(2)})
	set = AppendBatch(set, BatchSpec{BaseOffset: 2, LeaderEpoch: 7, Records: recs(1)})
	res, err := DecodeRecordSet(set, "t", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []int32{3, 3, 7}
	if len(res.Epochs) != len(want) {
		t.Fatalf("epochs %v", res.Epochs)
	}
	for i := range want {
		if res.Epochs[i] != want[i] {
			t.Fatalf("epochs %v, want %v", res.Epochs, want)
		}
	}
}
