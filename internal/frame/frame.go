// Package frame implements WebSocket (RFC 6455) frame header encoding and
// decoding, in-place payload masking, and close-frame parsing
package frame

import (
	"encoding/binary"
	"errors"
	"unicode/utf8"
)

// Opcode is a WebSocket frame opcode (RFC 6455 section 5.2)
type Opcode byte

// Frame opcodes defined by RFC 6455
const (
	OpContinuation Opcode = 0x0
	OpText         Opcode = 0x1
	OpBinary       Opcode = 0x2
	OpClose        Opcode = 0x8
	OpPing         Opcode = 0x9
	OpPong         Opcode = 0xA
)

// Frame header size bounds and the control-frame payload limit
const (
	MinHeaderSize     = 2
	MaxHeaderSize     = 14
	MaxControlPayload = 125
)

// RSV bit masks for byte 0 of a frame header
const (
	RSV1Bit byte = 0x40
	RSV2Bit byte = 0x20
	RSV3Bit byte = 0x10
)

// bitFIN and bitMasked share 0x80 because each is the high bit of its own byte
const (
	bitFIN      byte = 0x80
	bitMasked   byte = 0x80
	len7Bits    byte = 0x7F // low 7 bits of byte 1: payload length or marker
	len16Marker byte = 126
	len64Marker byte = 127
)

// CloseNoStatusReceived is the RFC 6455 code reported for an empty close payload
const CloseNoStatusReceived = 1005

// Errors returned by header decoding, encoding, and close-frame parsing
var (
	ErrShortHeader        = errors.New("frame: buffer shorter than frame header")
	ErrShortBuffer        = errors.New("frame: buffer too small for frame header")
	ErrReservedOpcode     = errors.New("frame: reserved opcode")
	ErrFragmentedControl  = errors.New("frame: fragmented control frame")
	ErrControlLength      = errors.New("frame: control frame payload exceeds 125 bytes")
	ErrNonMinimalLength   = errors.New("frame: non-minimal payload length encoding")
	ErrLengthHighBit      = errors.New("frame: 64-bit payload length with high bit set")
	ErrInvalidLength      = errors.New("frame: negative payload length")
	ErrUnexpectedRSV      = errors.New("frame: unexpected RSV bits")
	ErrClosePayloadLength = errors.New("frame: close payload of length 1")
	ErrCloseReasonUTF8    = errors.New("frame: close reason is not valid UTF-8")
)

// Header holds the decoded fields of a WebSocket frame header
type Header struct {
	FIN     bool
	RSV1    bool
	RSV2    bool
	RSV3    bool
	Opcode  Opcode
	Masked  bool
	MaskKey [4]byte
	Length  int64
}

// IsControl reports whether o is a control opcode (close, ping, pong)
func (o Opcode) IsControl() bool { return o&0x8 != 0 }

// IsData reports whether o is a data opcode (continuation, text, binary)
func (o Opcode) IsData() bool { return o <= OpBinary }

// IsReserved reports whether o is not one of the opcodes defined by RFC 6455
func (o Opcode) IsReserved() bool {
	switch o {
	case OpContinuation, OpText, OpBinary, OpClose, OpPing, OpPong:
		return false
	}
	return true
}

// RSV returns the RSV1..RSV3 bits of h packed into a byte
func (h Header) RSV() byte {
	var b byte
	if h.RSV1 {
		b |= RSV1Bit
	}
	if h.RSV2 {
		b |= RSV2Bit
	}
	if h.RSV3 {
		b |= RSV3Bit
	}
	return b
}

// ValidateRSV returns ErrUnexpectedRSV if h sets any RSV bit outside allowed
func ValidateRSV(h Header, allowed byte) error {
	if h.RSV()&^allowed != 0 {
		return ErrUnexpectedRSV
	}
	return nil
}

// HeaderSize returns the full header length in bytes given the first two bytes
func HeaderSize(b0, b1 byte) int {
	_ = b0 // only byte 1 determines size; b0 accepted for a symmetric call site
	n := MinHeaderSize
	switch b1 & len7Bits {
	case len16Marker:
		n += 2
	case len64Marker:
		n += 8
	}
	if b1&bitMasked != 0 {
		n += 4
	}
	return n
}

// DecodeHeader parses a frame header from buf and returns it with its byte length
func DecodeHeader(buf []byte) (Header, int, error) {
	if len(buf) < MinHeaderSize {
		return Header{}, 0, ErrShortHeader
	}
	b0, b1 := buf[0], buf[1]

	var h Header
	h.FIN = b0&bitFIN != 0
	h.RSV1 = b0&RSV1Bit != 0
	h.RSV2 = b0&RSV2Bit != 0
	h.RSV3 = b0&RSV3Bit != 0
	h.Opcode = Opcode(b0 & 0x0F)
	h.Masked = b1&bitMasked != 0

	if h.Opcode.IsReserved() {
		return Header{}, 0, ErrReservedOpcode
	}
	len7 := b1 & len7Bits
	if h.Opcode.IsControl() {
		if !h.FIN {
			return Header{}, 0, ErrFragmentedControl
		}
		if len7 > MaxControlPayload {
			return Header{}, 0, ErrControlLength
		}
	}

	n := MinHeaderSize
	switch len7 {
	case len16Marker:
		if len(buf) < n+2 {
			return Header{}, 0, ErrShortHeader
		}
		v := binary.BigEndian.Uint16(buf[n:])
		// RFC 6455 mandates the shortest length encoding
		if v <= MaxControlPayload {
			return Header{}, 0, ErrNonMinimalLength
		}
		h.Length = int64(v)
		n += 2
	case len64Marker:
		if len(buf) < n+8 {
			return Header{}, 0, ErrShortHeader
		}
		v := binary.BigEndian.Uint64(buf[n:])
		if v&(1<<63) != 0 {
			return Header{}, 0, ErrLengthHighBit
		}
		if v <= 65535 {
			return Header{}, 0, ErrNonMinimalLength
		}
		h.Length = int64(v)
		n += 8
	default:
		h.Length = int64(len7)
	}

	if h.Masked {
		if len(buf) < n+4 {
			return Header{}, 0, ErrShortHeader
		}
		h.MaskKey = [4]byte{buf[n], buf[n+1], buf[n+2], buf[n+3]}
		n += 4
	}
	return h, n, nil
}

// EncodeHeader writes h into buf and returns the number of bytes written
func EncodeHeader(buf []byte, h Header) (int, error) {
	if h.Opcode.IsReserved() {
		return 0, ErrReservedOpcode
	}
	if h.Length < 0 {
		return 0, ErrInvalidLength
	}
	if h.Opcode.IsControl() {
		if !h.FIN {
			return 0, ErrFragmentedControl
		}
		if h.Length > MaxControlPayload {
			return 0, ErrControlLength
		}
	}

	need := MinHeaderSize
	switch {
	case h.Length > 65535:
		need += 8
	case h.Length > MaxControlPayload:
		need += 2
	}
	if h.Masked {
		need += 4
	}
	if len(buf) < need {
		return 0, ErrShortBuffer
	}

	b0 := byte(h.Opcode)
	if h.FIN {
		b0 |= bitFIN
	}
	b0 |= h.RSV()
	buf[0] = b0

	var b1 byte
	if h.Masked {
		b1 = bitMasked
	}
	n := MinHeaderSize
	switch {
	case h.Length > 65535:
		buf[1] = b1 | len64Marker
		binary.BigEndian.PutUint64(buf[n:], uint64(h.Length))
		n += 8
	case h.Length > MaxControlPayload:
		buf[1] = b1 | len16Marker
		binary.BigEndian.PutUint16(buf[n:], uint16(h.Length))
		n += 2
	default:
		buf[1] = b1 | byte(h.Length)
	}

	if h.Masked {
		buf[n] = h.MaskKey[0]
		buf[n+1] = h.MaskKey[1]
		buf[n+2] = h.MaskKey[2]
		buf[n+3] = h.MaskKey[3]
		n += 4
	}
	return n, nil
}

// IsValidReceivedCloseCode reports whether code is a valid received close code
func IsValidReceivedCloseCode(code int) bool {
	return (code >= 1000 && code <= 1003) ||
		(code >= 1007 && code <= 1014) ||
		(code >= 3000 && code <= 4999)
}

// IsValidSentCloseCode reports whether code may be placed on the wire in a close
// frame. The sendable set mirrors the receivable set, so 1004, 1005, 1006, 1015,
// codes below 1000, and the reserved gaps are rejected
func IsValidSentCloseCode(code int) bool {
	return IsValidReceivedCloseCode(code)
}

// ParseClose splits a close-frame payload into its status code and UTF-8 reason
func ParseClose(p []byte) (code int, reason []byte, err error) {
	switch len(p) {
	case 0:
		return CloseNoStatusReceived, nil, nil
	case 1:
		return 0, nil, ErrClosePayloadLength
	}
	code = int(binary.BigEndian.Uint16(p))
	reason = p[2:]
	if !utf8.Valid(reason) {
		return 0, nil, ErrCloseReasonUTF8
	}
	return code, reason, nil
}
