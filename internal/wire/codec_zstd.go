package wire

import (
	"bytes"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// ZstdMaxWindow caps the decode window a Zstd frame may ask for. Kafka
// producers' default levels use a few MiB; a frame asking for more fails as a
// corrupt batch instead of allocating it.
const ZstdMaxWindow = 32 << 20

// zstdCodec decodes Zstd batches as a stream. Decoders are expensive to make,
// so they are pooled: Close returns one. Each decoder runs synchronously
// (concurrency 1); parallelism comes from decoding partitions in parallel.
type zstdCodec struct{}

var zstdDecoders sync.Pool // *zstd.Decoder

func (zstdCodec) NewReader(src []byte) (io.Reader, error) {
	d, _ := zstdDecoders.Get().(*zstd.Decoder)
	if d == nil {
		var err error
		d, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(ZstdMaxWindow))
		if err != nil {
			return nil, err
		}
	}
	// A *bytes.Reader, not a *bytes.Buffer: given a buffer, Reset would
	// decode the whole frame up front instead of streaming it.
	if err := d.Reset(bytes.NewReader(src)); err != nil {
		zstdDecoders.Put(d)
		return nil, err
	}
	return &zstdStream{d: d}, nil
}

type zstdStream struct{ d *zstd.Decoder }

func (s *zstdStream) Read(p []byte) (int, error) {
	if s.d == nil {
		return 0, io.ErrClosedPipe
	}
	return s.d.Read(p)
}

// Close returns the decoder to the pool. It is safe to call more than once.
func (s *zstdStream) Close() error {
	if s.d != nil {
		s.d.Reset(nil)
		zstdDecoders.Put(s.d)
		s.d = nil
	}
	return nil
}
