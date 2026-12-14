package wire

import (
	"fmt"
	"io"
	"sync"
)

// Compression codec IDs (RecordBatch attribute bits 0-2).
const (
	CompressionNone   int8 = 0
	CompressionGzip   int8 = 1
	CompressionSnappy int8 = 2
	CompressionLZ4    int8 = 3
	CompressionZstd   int8 = 4
)

// Codec decompresses a batch's records section as a stream. The decoder stops
// at MaxBatchBytes, so a decompression bomb costs CPU, not memory. NewReader
// is called concurrently. A reader that is an io.Closer is closed once its
// batch is done or abandoned mid-stream, and never read after Close.
type Codec interface {
	NewReader(src []byte) (io.Reader, error)
}

// ErrUnsupportedCodec is wrapped when a batch uses a codec ID Kafka does not
// define (5-7), or one removed with RegisterCodec(id, nil).
var ErrUnsupportedCodec = fmt.Errorf("wire: unsupported compression codec")

// codecs holds the registered codecs, the built-in ones (codec_*.go) by default.
var (
	codecMu sync.RWMutex
	codecs  = map[int8]Codec{
		CompressionGzip:   gzipCodec{},
		CompressionSnappy: snappyCodec{},
		CompressionLZ4:    lz4Codec{},
		CompressionZstd:   zstdCodec{},
	}
)

// RegisterCodec installs a decompressor for a codec ID, replacing the built-in
// one. A nil Codec removes it, so batches with that ID fail with
// ErrUnsupportedCodec.
func RegisterCodec(id int8, c Codec) {
	codecMu.Lock()
	defer codecMu.Unlock()
	if c == nil {
		delete(codecs, id)
		return
	}
	codecs[id] = c
}

func lookupCodec(id int8) (Codec, bool) {
	codecMu.RLock()
	defer codecMu.RUnlock()
	c, ok := codecs[id]
	return c, ok
}

// BuiltinCodec returns kago's own codec for id, or nil; tests use it to undo
// RegisterCodec.
func BuiltinCodec(id int8) Codec {
	switch id {
	case CompressionGzip:
		return gzipCodec{}
	case CompressionSnappy:
		return snappyCodec{}
	case CompressionLZ4:
		return lz4Codec{}
	case CompressionZstd:
		return zstdCodec{}
	}
	return nil
}
