package wire

import (
	"bytes"
	"io"
	"sync"

	"github.com/pierrec/lz4/v4"
)

// lz4Codec decodes LZ4 batches in the LZ4 frame format (RecordBatch v2 uses
// standard frames; the broken framing of message format v0/v1 never reaches
// kago). Readers are pooled: Close returns one.
type lz4Codec struct{}

var lz4Readers = sync.Pool{New: func() any { return lz4.NewReader(nil) }}

func (lz4Codec) NewReader(src []byte) (io.Reader, error) {
	r := lz4Readers.Get().(*lz4.Reader)
	r.Reset(bytes.NewReader(src))
	return &lz4Stream{r: r}, nil
}

type lz4Stream struct{ r *lz4.Reader }

func (s *lz4Stream) Read(p []byte) (int, error) {
	if s.r == nil {
		return 0, io.ErrClosedPipe
	}
	return s.r.Read(p)
}

// Close returns the reader to the pool. It is safe to call more than once.
func (s *lz4Stream) Close() error {
	if s.r != nil {
		s.r.Reset(nil)
		lz4Readers.Put(s.r)
		s.r = nil
	}
	return nil
}
