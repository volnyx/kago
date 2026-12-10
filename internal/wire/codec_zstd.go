package wire

import "io"

// zstdCodec decodes Zstd batches.
//
// The design uses github.com/klauspost/compress/zstd. It cannot be downloaded
// in the environment this build was made in, so the codec reports
// ErrUnsupportedCodec until the module is added; that change is confined to
// this file.
type zstdCodec struct{}

func (zstdCodec) NewReader([]byte) (io.Reader, error) {
	return nil, missingLibrary("Zstd", "github.com/klauspost/compress")
}
