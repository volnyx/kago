// Package wire implements the Kafka wire protocol for the 13 APIs kago pins,
// plus RecordBatch v2. It also carries the flexible-encoding primitives
// (compact strings, bytes and arrays, tagged fields) that later protocol
// versions need; the pinned versions do not use them yet.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// Encoder appends big-endian primitives to a byte slice. No reflection, no io.Writer.
type Encoder struct {
	b []byte
}

// NewEncoder returns an encoder that appends to buf[:0].
func NewEncoder(buf []byte) *Encoder { return &Encoder{b: buf[:0]} }

func (e *Encoder) Bytes() []byte { return e.b }
func (e *Encoder) Len() int      { return len(e.b) }

func (e *Encoder) Int8(v int8) { e.b = append(e.b, byte(v)) }
func (e *Encoder) Bool(v bool) {
	if v {
		e.b = append(e.b, 1)
	} else {
		e.b = append(e.b, 0)
	}
}
func (e *Encoder) Int16(v int16)   { e.b = binary.BigEndian.AppendUint16(e.b, uint16(v)) }
func (e *Encoder) Int32(v int32)   { e.b = binary.BigEndian.AppendUint32(e.b, uint32(v)) }
func (e *Encoder) Int64(v int64)   { e.b = binary.BigEndian.AppendUint64(e.b, uint64(v)) }
func (e *Encoder) Uint32(v uint32) { e.b = binary.BigEndian.AppendUint32(e.b, v) }

// Varint appends a zigzag varint (Kafka's varint and varlong).
func (e *Encoder) Varint(v int64) { e.b = binary.AppendVarint(e.b, v) }

func (e *Encoder) String(s string) {
	e.Int16(int16(len(s)))
	e.b = append(e.b, s...)
}

// NullableString writes -1 for nil.
func (e *Encoder) NullableString(s *string) {
	if s == nil {
		e.Int16(-1)
		return
	}
	e.String(*s)
}

// BytesField writes an int32-length byte field; nil writes -1 (null).
func (e *Encoder) BytesField(b []byte) {
	if b == nil {
		e.Int32(-1)
		return
	}
	e.Int32(int32(len(b)))
	e.b = append(e.b, b...)
}

// Raw appends bytes with no length prefix.
func (e *Encoder) Raw(b []byte) { e.b = append(e.b, b...) }

// ArrayLen writes an int32 array length; n < 0 writes null.
func (e *Encoder) ArrayLen(n int) { e.Int32(int32(n)) }

// VarBytes writes a varint-length byte field (record key/value); nil writes -1.
func (e *Encoder) VarBytes(b []byte) {
	if b == nil {
		e.Varint(-1)
		return
	}
	e.Varint(int64(len(b)))
	e.b = append(e.b, b...)
}

// ---------- flexible encoding (KIP-482) ----------
//
// Flexible versions length-prefix strings, bytes and arrays with an unsigned
// varint holding length+1 (0 = null) and end every struct with a tagged-field
// section. None of kago's pinned versions are flexible; these primitives exist
// so KIP-848 or fetch sessions are additions, not a codec rewrite.

// Uvarint appends an unsigned varint.
func (e *Encoder) Uvarint(v uint64) { e.b = binary.AppendUvarint(e.b, v) }

// CompactString writes a non-null compact string.
func (e *Encoder) CompactString(s string) {
	e.Uvarint(uint64(len(s)) + 1)
	e.b = append(e.b, s...)
}

// CompactNullableString writes a compact string; nil writes null (0).
func (e *Encoder) CompactNullableString(s *string) {
	if s == nil {
		e.Uvarint(0)
		return
	}
	e.CompactString(*s)
}

// CompactBytes writes compact bytes; nil writes null (0).
func (e *Encoder) CompactBytes(b []byte) {
	if b == nil {
		e.Uvarint(0)
		return
	}
	e.Uvarint(uint64(len(b)) + 1)
	e.b = append(e.b, b...)
}

// CompactArrayLen writes a compact array length; n < 0 writes null.
func (e *Encoder) CompactArrayLen(n int) {
	if n < 0 {
		e.Uvarint(0)
		return
	}
	e.Uvarint(uint64(n) + 1)
}

// TaggedField is one entry of a tagged-field section.
type TaggedField struct {
	Tag  uint32
	Data []byte
}

// Tags writes a tagged-field section. Tags must be in ascending order with no
// duplicates, as the protocol requires; nil or empty writes an empty section.
func (e *Encoder) Tags(fields []TaggedField) {
	e.Uvarint(uint64(len(fields)))
	for _, f := range fields {
		e.Uvarint(uint64(f.Tag))
		e.Uvarint(uint64(len(f.Data)))
		e.b = append(e.b, f.Data...)
	}
}

// Placeholder32 reserves 4 bytes and returns their position for PatchInt32.
func (e *Encoder) Placeholder32() int {
	p := len(e.b)
	e.b = append(e.b, 0, 0, 0, 0)
	return p
}

// PatchInt32 overwrites a reserved int32.
func (e *Encoder) PatchInt32(pos int, v int32) {
	binary.BigEndian.PutUint32(e.b[pos:], uint32(v))
}

// Decoder walks a byte slice with a sticky error: after the first failure every
// read returns a zero value, so decode functions read straight through and
// check Err once at the end.
type Decoder struct {
	b   []byte
	off int
	err error
}

// ErrShort is returned when a field runs past the end of the buffer.
var ErrShort = errors.New("wire: short buffer")

// ErrBadLength is returned for a negative or impossible length.
var ErrBadLength = errors.New("wire: bad length")

func NewDecoder(b []byte) *Decoder { return &Decoder{b: b} }

func (d *Decoder) Err() error     { return d.err }
func (d *Decoder) Remaining() int { return len(d.b) - d.off }
func (d *Decoder) Offset() int    { return d.off }

// Fail records err if no error is recorded yet.
func (d *Decoder) Fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

func (d *Decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || n > len(d.b)-d.off {
		d.err = ErrShort
		return nil
	}
	p := d.b[d.off : d.off+n : d.off+n]
	d.off += n
	return p
}

func (d *Decoder) Int8() int8 {
	p := d.take(1)
	if p == nil {
		return 0
	}
	return int8(p[0])
}

func (d *Decoder) Bool() bool { return d.Int8() != 0 }

func (d *Decoder) Int16() int16 {
	p := d.take(2)
	if p == nil {
		return 0
	}
	return int16(binary.BigEndian.Uint16(p))
}

func (d *Decoder) Int32() int32 {
	p := d.take(4)
	if p == nil {
		return 0
	}
	return int32(binary.BigEndian.Uint32(p))
}

func (d *Decoder) Uint32() uint32 {
	p := d.take(4)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint32(p)
}

func (d *Decoder) Int64() int64 {
	p := d.take(8)
	if p == nil {
		return 0
	}
	return int64(binary.BigEndian.Uint64(p))
}

// Varint reads a zigzag varint.
func (d *Decoder) Varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b[d.off:])
	if n <= 0 {
		d.err = ErrShort
		return 0
	}
	d.off += n
	return v
}

func (d *Decoder) String() string {
	n := int(d.Int16())
	if d.err != nil {
		return ""
	}
	if n < 0 {
		d.err = ErrBadLength
		return ""
	}
	p := d.take(n)
	return string(p)
}

// NullableString returns nil for a null string.
func (d *Decoder) NullableString() *string {
	n := int(d.Int16())
	if d.err != nil || n == -1 {
		return nil
	}
	if n < 0 {
		d.err = ErrBadLength
		return nil
	}
	s := string(d.take(n))
	if d.err != nil {
		return nil
	}
	return &s
}

// BytesField reads an int32-length byte field. The result aliases the buffer;
// null returns nil.
func (d *Decoder) BytesField() []byte {
	n := int(d.Int32())
	if d.err != nil || n == -1 {
		return nil
	}
	if n < 0 {
		d.err = ErrBadLength
		return nil
	}
	p := d.take(n)
	if p == nil && d.err == nil {
		return []byte{}
	}
	return p
}

// VarBytes reads a varint-length byte field; -1 returns nil.
func (d *Decoder) VarBytes() []byte {
	n := d.Varint()
	if d.err != nil || n == -1 {
		return nil
	}
	if n < 0 || n > math.MaxInt32 {
		d.err = ErrBadLength
		return nil
	}
	p := d.take(int(n))
	if p == nil && d.err == nil {
		return []byte{}
	}
	return p
}

// ArrayLen reads an int32 array length. minElem is the smallest encoded size of
// one element; the count is rejected if the remaining buffer cannot hold it, so
// a corrupt count can never drive a large allocation. Null (-1) returns -1.
func (d *Decoder) ArrayLen(minElem int) int {
	n := int(d.Int32())
	if d.err != nil {
		return 0
	}
	if n == -1 {
		return -1
	}
	if n < 0 {
		d.err = ErrBadLength
		return 0
	}
	if minElem < 1 {
		minElem = 1
	}
	if n > d.Remaining()/minElem {
		d.err = fmt.Errorf("%w: array of %d", ErrBadLength, n)
		return 0
	}
	return n
}

// Uvarint reads an unsigned varint.
func (d *Decoder) Uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b[d.off:])
	if n <= 0 {
		d.err = ErrShort
		return 0
	}
	d.off += n
	return v
}

// compactLen reads a compact length (length+1, 0 = null). It returns -1 for
// null and rejects lengths the remaining buffer cannot hold.
func (d *Decoder) compactLen(minElem int) int {
	n := d.Uvarint()
	if d.err != nil {
		return 0
	}
	if n == 0 {
		return -1
	}
	if minElem < 1 {
		minElem = 1
	}
	if n-1 > uint64(d.Remaining()/minElem) {
		d.err = fmt.Errorf("%w: compact length %d", ErrBadLength, n-1)
		return 0
	}
	return int(n - 1)
}

// CompactString reads a non-null compact string.
func (d *Decoder) CompactString() string {
	n := d.compactLen(1)
	if d.err != nil {
		return ""
	}
	if n < 0 {
		d.err = ErrBadLength
		return ""
	}
	return string(d.take(n))
}

// CompactNullableString reads a compact string; null returns nil.
func (d *Decoder) CompactNullableString() *string {
	n := d.compactLen(1)
	if d.err != nil || n < 0 {
		return nil
	}
	s := string(d.take(n))
	if d.err != nil {
		return nil
	}
	return &s
}

// CompactBytes reads compact bytes, aliasing the buffer; null returns nil.
func (d *Decoder) CompactBytes() []byte {
	n := d.compactLen(1)
	if d.err != nil || n < 0 {
		return nil
	}
	p := d.take(n)
	if p == nil && d.err == nil {
		return []byte{}
	}
	return p
}

// CompactArrayLen reads a compact array length, bounds-checked like ArrayLen.
// Null returns -1.
func (d *Decoder) CompactArrayLen(minElem int) int { return d.compactLen(minElem) }

// Tags reads a tagged-field section. Unknown tags are how newer brokers add
// fields, so callers keep the ones they understand and ignore the rest. Tags
// out of ascending order, duplicated, or longer than the buffer fail.
func (d *Decoder) Tags() []TaggedField {
	count := d.Uvarint() // a plain count, not count+1
	if d.err != nil || count == 0 {
		return nil
	}
	if count > uint64(d.Remaining()/2) { // each field takes at least 2 bytes
		d.err = fmt.Errorf("%w: %d tagged fields", ErrBadLength, count)
		return nil
	}
	out := make([]TaggedField, 0, count)
	last := int64(-1)
	for i := uint64(0); i < count; i++ {
		tag := d.Uvarint()
		size := d.Uvarint()
		if d.err != nil {
			return nil
		}
		if tag > math.MaxUint32 || int64(tag) <= last {
			d.err = fmt.Errorf("%w: tagged field %d out of order", ErrBadLength, tag)
			return nil
		}
		if size > uint64(d.Remaining()) {
			d.err = ErrShort
			return nil
		}
		last = int64(tag)
		out = append(out, TaggedField{Tag: uint32(tag), Data: d.take(int(size))})
	}
	return out
}

// Count clamps a possibly-null array length to >= 0.
func Count(n int) int {
	if n < 0 {
		return 0
	}
	return n
}

// Skip advances n bytes.
func (d *Decoder) Skip(n int) { d.take(n) }

// Rest returns the unread bytes.
func (d *Decoder) Rest() []byte {
	if d.err != nil {
		return nil
	}
	p := d.b[d.off:]
	d.off = len(d.b)
	return p
}
