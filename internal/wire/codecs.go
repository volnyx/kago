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

// Codec decompresses one RecordBatch records section as a stream. kago reads
// the stream record by record and stops at MaxBatchBytes, so a codec never
// has to inflate a whole batch (and a decompression bomb costs CPU, not
// memory). Only decompression is needed: kago never produces. NewReader is
// called concurrently (partitions decode in parallel).
type Codec interface {
	NewReader(src []byte) (io.Reader, error)
}

// ErrUnsupportedCodec is wrapped when a batch uses a codec kago cannot decode.
var ErrUnsupportedCodec = fmt.Errorf("wire: unsupported compression codec")

// The built-in codecs, one per file (codec_gzip.go, codec_snappy.go,
// codec_lz4.go, codec_zstd.go). RegisterCodec replaces any of them.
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

// missingLibrary is the body of a built-in codec whose library is not in this
// build. It returns ErrUnsupportedCodec, which is fatal for the partition, and
// names the library so the fix is obvious.
func missingLibrary(name, module string) error {
	return fmt.Errorf("%w: %s needs %s, which is not in this build (register a Codec, or add the module)", ErrUnsupportedCodec, name, module)
}

// BuiltinCodec returns the codec kago ships for id (tests restore it after
// replacing it), or nil.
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
