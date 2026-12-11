package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"

	"github.com/klauspost/compress/snappy"
)

// snappyCodec decodes Snappy batches in Kafka's xerial framing (the Java
// producer's: a 16-byte header, then blocks each prefixed with a 4-byte
// big-endian length) or as one raw Snappy block (librdkafka's). Xerial blocks
// are decoded one at a time; a raw block is decoded whole on the first Read.
// Snappy cannot expand data more than about 21 times, so a declared length
// beyond that is corrupt and is refused before anything is allocated.
type snappyCodec struct{}

var xerialMagic = []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0}

// snappyMaxRatio bounds decoded/encoded size: a 3-byte copy op yields at most
// 64 bytes.
const snappyMaxRatio = 22

var errSnappyLength = errors.New("snappy: decoded length out of range")

var snappyBufs sync.Pool // *[]byte, decode buffers

func (snappyCodec) NewReader(src []byte) (io.Reader, error) {
	s := &snappyStream{src: src, open: true}
	if len(src) >= 16 && bytes.Equal(src[:8], xerialMagic) {
		s.src, s.xerial = src[16:], true
	}
	if b, ok := snappyBufs.Get().(*[]byte); ok {
		s.buf = b
	}
	return s, nil
}

type snappyStream struct {
	src    []byte  // blocks not yet decoded
	buf    *[]byte // decode buffer, pooled and reused across blocks
	out    []byte  // decoded bytes not yet read
	xerial bool
	open   bool
}

func (s *snappyStream) Read(p []byte) (int, error) {
	if !s.open {
		return 0, io.ErrClosedPipe
	}
	for len(s.out) == 0 {
		if len(s.src) == 0 {
			return 0, io.EOF
		}
		block := s.src
		if s.xerial {
			if len(s.src) < 4 {
				return 0, io.ErrUnexpectedEOF
			}
			n := binary.BigEndian.Uint32(s.src)
			if uint64(n) > uint64(len(s.src)-4) {
				return 0, io.ErrUnexpectedEOF
			}
			block, s.src = s.src[4:4+n], s.src[4+n:]
		} else {
			s.src = nil
		}
		dl, err := snappy.DecodedLen(block)
		if err != nil {
			return 0, err
		}
		if dl < 0 || dl > snappyMaxRatio*len(block)+32 {
			return 0, errSnappyLength
		}
		if s.buf == nil {
			s.buf = new([]byte)
		}
		if cap(*s.buf) < dl {
			*s.buf = make([]byte, dl)
		}
		if s.out, err = snappy.Decode((*s.buf)[:dl], block); err != nil {
			return 0, err
		}
	}
	n := copy(p, s.out)
	s.out = s.out[n:]
	return n, nil
}

// Close returns the decode buffer to the pool. It is safe to call more than
// once.
func (s *snappyStream) Close() error {
	if s.open {
		s.open, s.src, s.out = false, nil, nil
		if s.buf != nil && cap(*s.buf) <= 1<<20 { // do not pin a large raw block
			snappyBufs.Put(s.buf)
		}
		s.buf = nil
	}
	return nil
}
