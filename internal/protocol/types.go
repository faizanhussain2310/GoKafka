package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

// Kafka wire protocol primitive types
// The protocol uses big-endian byte order for all integer types

var (
	ErrInvalidData = errors.New("invalid protocol data")
	ErrBufferTooSmall = errors.New("buffer too small")
)

// Decoder reads Kafka protocol types from a byte slice
type Decoder struct {
	buf []byte
	off int
}

// NewDecoder creates a new decoder for the given buffer
func NewDecoder(buf []byte) *Decoder {
	return &Decoder{buf: buf, off: 0}
}

// Remaining returns the number of unread bytes
func (d *Decoder) Remaining() int {
	return len(d.buf) - d.off
}

// ReadInt8 reads an 8-bit signed integer
func (d *Decoder) ReadInt8() (int8, error) {
	if d.off+1 > len(d.buf) {
		return 0, ErrBufferTooSmall
	}
	val := int8(d.buf[d.off])
	d.off++
	return val, nil
}

// ReadInt16 reads a 16-bit signed integer (big-endian)
func (d *Decoder) ReadInt16() (int16, error) {
	if d.off+2 > len(d.buf) {
		return 0, ErrBufferTooSmall
	}
	val := int16(binary.BigEndian.Uint16(d.buf[d.off:]))
	d.off += 2
	return val, nil
}

// ReadInt32 reads a 32-bit signed integer (big-endian)
func (d *Decoder) ReadInt32() (int32, error) {
	if d.off+4 > len(d.buf) {
		return 0, ErrBufferTooSmall
	}
	val := int32(binary.BigEndian.Uint32(d.buf[d.off:]))
	d.off += 4
	return val, nil
}

// ReadInt64 reads a 64-bit signed integer (big-endian)
func (d *Decoder) ReadInt64() (int64, error) {
	if d.off+8 > len(d.buf) {
		return 0, ErrBufferTooSmall
	}
	val := int64(binary.BigEndian.Uint64(d.buf[d.off:]))
	d.off += 8
	return val, nil
}

// ReadString reads a string with int16 length prefix (-1 = null)
func (d *Decoder) ReadString() (string, error) {
	length, err := d.ReadInt16()
	if err != nil {
		return "", err
	}
	if length == -1 {
		return "", nil // null string
	}
	if length < 0 {
		return "", ErrInvalidData
	}
	if d.off+int(length) > len(d.buf) {
		return "", ErrBufferTooSmall
	}
	str := string(d.buf[d.off : d.off+int(length)])
	d.off += int(length)
	return str, nil
}

// ReadBytes reads a byte array with int32 length prefix (-1 = null)
func (d *Decoder) ReadBytes() ([]byte, error) {
	length, err := d.ReadInt32()
	if err != nil {
		return nil, err
	}
	if length == -1 {
		return nil, nil // null bytes
	}
	if length < 0 {
		return nil, ErrInvalidData
	}
	if d.off+int(length) > len(d.buf) {
		return nil, ErrBufferTooSmall
	}
	bytes := make([]byte, length)
	copy(bytes, d.buf[d.off:d.off+int(length)])
	d.off += int(length)
	return bytes, nil
}

// ReadVarint reads a varint (zigzag encoded)
func (d *Decoder) ReadVarint() (int32, error) {
	u, err := d.ReadUvarint()
	if err != nil {
		return 0, err
	}
	// Zigzag decode
	return int32((u >> 1) ^ -(u & 1)), nil
}

// ReadUvarint reads an unsigned varint
func (d *Decoder) ReadUvarint() (uint32, error) {
	var x uint32
	var s uint
	for i := 0; ; i++ {
		if d.off >= len(d.buf) {
			return 0, ErrBufferTooSmall
		}
		b := d.buf[d.off]
		d.off++
		if i == 5 {
			return 0, ErrInvalidData // overflow
		}
		if b < 0x80 {
			return x | uint32(b)<<s, nil
		}
		x |= uint32(b&0x7f) << s
		s += 7
	}
}

// ReadVarlong reads a varlong (zigzag encoded)
func (d *Decoder) ReadVarlong() (int64, error) {
	u, err := d.ReadUvarlong()
	if err != nil {
		return 0, err
	}
	// Zigzag decode
	return int64((u >> 1) ^ -(u & 1)), nil
}

// ReadUvarlong reads an unsigned varlong
func (d *Decoder) ReadUvarlong() (uint64, error) {
	var x uint64
	var s uint
	for i := 0; ; i++ {
		if d.off >= len(d.buf) {
			return 0, ErrBufferTooSmall
		}
		b := d.buf[d.off]
		d.off++
		if i == 10 {
			return 0, ErrInvalidData // overflow
		}
		if b < 0x80 {
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
}

// Encoder writes Kafka protocol types to a buffer
type Encoder struct {
	buf []byte
}

// NewEncoder creates a new encoder
func NewEncoder() *Encoder {
	return &Encoder{buf: make([]byte, 0, 1024)}
}

// Bytes returns the encoded bytes
func (e *Encoder) Bytes() []byte {
	return e.buf
}

// WriteInt8 writes an 8-bit signed integer
func (e *Encoder) WriteInt8(v int8) {
	e.buf = append(e.buf, byte(v))
}

// WriteInt16 writes a 16-bit signed integer (big-endian)
func (e *Encoder) WriteInt16(v int16) {
	e.buf = append(e.buf, byte(v>>8), byte(v))
}

// WriteInt32 writes a 32-bit signed integer (big-endian)
func (e *Encoder) WriteInt32(v int32) {
	e.buf = append(e.buf, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// WriteInt64 writes a 64-bit signed integer (big-endian)
func (e *Encoder) WriteInt64(v int64) {
	e.buf = append(e.buf,
		byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// WriteString writes a string with int16 length prefix
func (e *Encoder) WriteString(s string) {
	if s == "" {
		e.WriteInt16(-1) // null string
		return
	}
	e.WriteInt16(int16(len(s)))
	e.buf = append(e.buf, []byte(s)...)
}

// WriteBytes writes a byte array with int32 length prefix
func (e *Encoder) WriteBytes(b []byte) {
	if b == nil {
		e.WriteInt32(-1) // null bytes
		return
	}
	e.WriteInt32(int32(len(b)))
	e.buf = append(e.buf, b...)
}

// WriteVarint writes a varint (zigzag encoded)
func (e *Encoder) WriteVarint(v int32) {
	// Zigzag encode
	uv := uint32((v << 1) ^ (v >> 31))
	e.WriteUvarint(uv)
}

// WriteUvarint writes an unsigned varint
func (e *Encoder) WriteUvarint(v uint32) {
	for v >= 0x80 {
		e.buf = append(e.buf, byte(v)|0x80)
		v >>= 7
	}
	e.buf = append(e.buf, byte(v))
}

// WriteVarlong writes a varlong (zigzag encoded)
func (e *Encoder) WriteVarlong(v int64) {
	// Zigzag encode
	uv := uint64((v << 1) ^ (v >> 63))
	e.WriteUvarlong(uv)
}

// WriteUvarlong writes an unsigned varlong
func (e *Encoder) WriteUvarlong(v uint64) {
	for v >= 0x80 {
		e.buf = append(e.buf, byte(v)|0x80)
		v >>= 7
	}
	e.buf = append(e.buf, byte(v))
}

// WriteRawBytes appends raw bytes without a length prefix
func (e *Encoder) WriteRawBytes(b []byte) {
	e.buf = append(e.buf, b...)
}

// ReadRawBytes reads raw bytes without a length prefix
func (d *Decoder) ReadRawBytes(n int) ([]byte, error) {
	if d.off+n > len(d.buf) {
		return nil, ErrBufferTooSmall
	}
	bytes := make([]byte, n)
	copy(bytes, d.buf[d.off:d.off+n])
	d.off += n
	return bytes, nil
}

// ReadAllRemaining returns all unread bytes from the decoder and advances the
// offset to the end of the buffer.  Used when the remaining bytes in the
// decoder are a self-contained payload (e.g. a compressed records section)
// that should be handled as a whole rather than parsed field-by-field.
func (d *Decoder) ReadAllRemaining() []byte {
	data := make([]byte, len(d.buf)-d.off)
	copy(data, d.buf[d.off:])
	d.off = len(d.buf)
	return data
}

// ReadFrom reads the entire reader into the decoder buffer
func (d *Decoder) ReadFrom(r io.Reader) (int64, error) {
	n, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}
	d.buf = append(d.buf, n...)
	return int64(len(n)), nil
}
