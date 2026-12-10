package wire

import (
	"bytes"
	"compress/gzip"
	"io"
)

// gzipCodec decodes gzip batches with the standard library, as a stream.
type gzipCodec struct{}

func (gzipCodec) NewReader(src []byte) (io.Reader, error) {
	return gzip.NewReader(bytes.NewReader(src))
}
