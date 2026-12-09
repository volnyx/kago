package wire

import (
	"bytes"
	"compress/gzip"
	"io"
)

// gzipCodec decodes gzip batches with the standard library.
type gzipCodec struct{}

func (gzipCodec) Decompress(src []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(io.LimitReader(r, maxDecompressed))
}
