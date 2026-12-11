package wire

import (
	"bytes"
	"io"
	"sync"

	"github.com/klauspost/compress/gzip"
)

// gzipCodec decodes gzip batches as a stream with klauspost/compress, which
// inflates about 1.6 times as fast as the standard library. Readers are pooled:
// Close returns one.
type gzipCodec struct{}

var gzipReaders sync.Pool // *gzip.Reader

func (gzipCodec) NewReader(src []byte) (io.Reader, error) {
	z, _ := gzipReaders.Get().(*gzip.Reader)
	var err error
	if z == nil {
		z, err = gzip.NewReader(bytes.NewReader(src))
	} else {
		err = z.Reset(bytes.NewReader(src))
	}
	if err != nil {
		return nil, err
	}
	z.Multistream(true)
	return &gzipStream{z: z}, nil
}

type gzipStream struct{ z *gzip.Reader }

func (s *gzipStream) Read(p []byte) (int, error) {
	if s.z == nil {
		return 0, io.ErrClosedPipe
	}
	return s.z.Read(p)
}

// Close returns the reader to the pool. It is safe to call more than once.
func (s *gzipStream) Close() error {
	if s.z != nil {
		gzipReaders.Put(s.z)
		s.z = nil
	}
	return nil
}
