package kago

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/codectest"
	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/wire"
)

type identityCodec struct{}

func (identityCodec) NewReader(b []byte) (io.Reader, error) { return bytes.NewReader(b), nil }

func TestUndefinedCodecStopsRun(t *testing.T) {
	for _, id := range []int8{5, 6, 7} {
		f := newFake(t, 1, map[string]int32{"orders": 1})
		f.ProduceBatch("orders", 0, kfake.BatchOpts{Codec: id, Compress: func(b []byte) []byte { return b }}, kfake.Rec{Value: []byte("x")})
		err := start(t, fastConfig(f, "g", "orders"), newCollector()).wait(t, 10*time.Second)
		if !errors.Is(err, ErrUnsupportedCodec) {
			t.Fatalf("codec %d: want ErrUnsupportedCodec, got %v", id, err)
		}
	}
}

// Every Kafka codec decodes out of the box, mixed in one partition.
func TestEveryCodecConsumedWithoutSetup(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 2})
	want := 0
	for round := 0; round < 3; round++ {
		for _, id := range codectest.All {
			var rs []kfake.Rec
			for j := 0; j < 50; j++ {
				rs = append(rs, kfake.Rec{Key: []byte(fmt.Sprint(id, "-", round, "-", j)), Value: bytes.Repeat([]byte("v"), 300)})
			}
			f.ProduceBatch("orders", int32(round%2), kfake.BatchOpts{Codec: id, Compress: codectest.Compressor(id)}, rs...)
			want += len(rs)
		}
		f.ProduceBatch("orders", 0, kfake.BatchOpts{Codec: CodecSnappy, Compress: codectest.SnappyRaw}, kfake.Rec{Value: []byte("raw snappy")})
		want++
	}
	col := newCollector()
	start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "every record in every codec", func() bool { return col.count() == want })
}

func TestRegisterCodecReplacesBuiltin(t *testing.T) {
	RegisterCodec(CodecSnappy, identityCodec{})
	t.Cleanup(func() { RegisterCodec(CodecSnappy, wire.BuiltinCodec(CodecSnappy)) })
	f := newFake(t, 1, map[string]int32{"orders": 1})
	f.ProduceBatch("orders", 0, kfake.BatchOpts{Codec: CodecSnappy, Compress: func(b []byte) []byte { return b }},
		kfake.Rec{Value: []byte("a")}, kfake.Rec{Value: []byte("b")})
	col := newCollector()
	start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "both records through the replaced codec", func() bool { return col.count() == 2 })
}
