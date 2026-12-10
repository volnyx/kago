package wire

import "io"

// lz4Codec decodes LZ4 batches in the LZ4 frame format.
//
// The design uses github.com/pierrec/lz4/v4. It cannot be downloaded in the
// environment this build was made in, so the codec reports
// ErrUnsupportedCodec until the module is added; that change is confined to
// this file.
type lz4Codec struct{}

func (lz4Codec) NewReader([]byte) (io.Reader, error) {
	return nil, missingLibrary("LZ4", "github.com/pierrec/lz4/v4")
}
