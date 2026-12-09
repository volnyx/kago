package wire

import (
	"testing"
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
