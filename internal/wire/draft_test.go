package wire

import (
	"testing"
)

// R8: a batch without timestamps (-1, NO_TIMESTAMP) decodes to the zero time.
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

// P2: each record carries the leader epoch of its batch.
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
