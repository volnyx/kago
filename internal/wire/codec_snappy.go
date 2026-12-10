package wire

import "io"

// snappyCodec decodes Snappy batches in Kafka's xerial framing (magic header,
// then length-prefixed Snappy blocks) or as a raw Snappy block.
//
// The design uses github.com/klauspost/compress/snappy. It cannot be
// downloaded in the environment this build was made in, so the codec reports
// ErrUnsupportedCodec until the module is added; that change is confined to
// this file.
type snappyCodec struct{}

func (snappyCodec) NewReader([]byte) (io.Reader, error) {
	return nil, missingLibrary("Snappy", "github.com/klauspost/compress")
}
