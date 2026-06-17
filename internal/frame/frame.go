// Package frame implements the RFC 6455 frame-header codec: encoding and
// decoding of frame headers on caller-provided buffers, opcode
// classification, the RSV-bit policy hook, and close-code rules.
//
// Clean-room: written from RFC 6455 and the IANA WebSocket Close Code Number
// registry only.
//
// Payload masking (the XOR transform over payload bytes) is deliberately NOT
// in this file; it has separate ownership within the package (mask.go).
//
// All functions here are allocation-free and escape-free: headers travel by
// value, buffers are caller-owned, and every error is a preallocated
// sentinel (per ADR-0001's M1 hot-path rules: errors.New at call time costs
// 1 alloc, fmt.Errorf costs 2 — neither appears on any decode/encode path).
package frame

import (
	"encoding/binary"
	"errors"
	"unicode/utf8"
)

// Opcode is the 4-bit frame opcode (RFC 6455 §5.2).
type Opcode byte

// Frame opcodes (RFC 6455 §11.8).
const (
	OpContinuation Opcode = 0x0
	OpText         Opcode = 0x1
	OpBinary       Opcode = 0x2
	OpClose        Opcode = 0x8
	OpPing         Opcode = 0x9
	OpPong         Opcode = 0xA
)

const (
	// MinHeaderSize is the smallest frame header: the 2 fixed bytes.
	MinHeaderSize = 2
	// MaxHeaderSize is the largest frame header: 2 fixed bytes + 8 bytes of
	// 64-bit extended payload length + 4 bytes of masking key.
	MaxHeaderSize = 14
	// MaxControlPayload is the largest control-frame payload (RFC 6455 §5.5).
	MaxControlPayload = 125
)

// RSV bit flags in their byte-0 wire positions (RFC 6455 §5.2). Used as the
// allowed set for ValidateRSV and returned by Header.RSV.
const (
	RSV1Bit byte = 0x40
	RSV2Bit byte = 0x20
	RSV3Bit byte = 0x10
)

// Wire-format bits and markers not exported to callers.
const (
	bitFIN      byte = 0x80 // byte 0: final fragment
	bitMasked   byte = 0x80 // byte 1: payload is masked
	len7Bits    byte = 0x7F // byte 1: 7-bit payload length
	len16Marker byte = 126  // 7-bit value announcing a 16-bit extended length
	len64Marker byte = 127  // 7-bit value announcing a 64-bit extended length
)

// CloseNoStatusReceived (1005) is reserved by RFC 6455 §7.4.1 to mean "no
// status code was present"; it must never appear on the wire. ParseClose
// reports it for an empty Close payload.
const CloseNoStatusReceived = 1005

// Preallocated sentinel errors. Decode/encode paths return only these; no
// error is constructed at call time (ADR-0001 M1 rule).
var (
	// ErrShortHeader reports a decode buffer that does not contain the
	// complete header. Use HeaderSize after reading the first 2 bytes to
	// learn the full size before calling DecodeHeader.
	ErrShortHeader = errors.New("frame: buffer shorter than frame header")
	// ErrShortBuffer reports an encode destination too small for the header.
	ErrShortBuffer = errors.New("frame: buffer too small for frame header")
	// ErrReservedOpcode reports a reserved/unknown opcode (0x3-0x7, 0xB-0xF).
	ErrReservedOpcode = errors.New("frame: reserved opcode")
	// ErrFragmentedControl reports a control frame with FIN=0 (RFC 6455 §5.5:
	// control frames MUST NOT be fragmented).
	ErrFragmentedControl = errors.New("frame: fragmented control frame")
	// ErrControlLength reports a control frame announcing a payload longer
	// than 125 bytes (RFC 6455 §5.5).
	ErrControlLength = errors.New("frame: control frame payload exceeds 125 bytes")
	// ErrNonMinimalLength reports an extended payload length that should have
	// used a shorter encoding (RFC 6455 §5.2: "the minimal number of bytes
	// MUST be used to encode the length").
	ErrNonMinimalLength = errors.New("frame: non-minimal payload length encoding")
	// ErrLengthHighBit reports a 64-bit payload length with the most
	// significant bit set (RFC 6455 §5.2 requires it to be 0).
	ErrLengthHighBit = errors.New("frame: 64-bit payload length with high bit set")
	// ErrInvalidLength reports an encode request with a negative payload length.
	ErrInvalidLength = errors.New("frame: negative payload length")
	// ErrUnexpectedRSV reports an RSV bit outside the negotiated set
	// (RFC 6455 §5.2: nonzero RSV without a negotiated extension means the
	// receiver MUST fail the connection).
	ErrUnexpectedRSV = errors.New("frame: unexpected RSV bits")
	// ErrClosePayloadLength reports a Close payload of length 1: a status
	// code is 2 bytes, so length 1 cannot carry one (RFC 6455 §5.5.1).
	ErrClosePayloadLength = errors.New("frame: close payload of length 1")
	// ErrCloseReasonUTF8 reports a Close reason that is not valid UTF-8
	// (RFC 6455 §5.5.1).
	ErrCloseReasonUTF8 = errors.New("frame: close reason is not valid UTF-8")
)

// Header is a decoded RFC 6455 frame header. It is a small value type
// (24 bytes): pass and return it by value so it never heap-escapes.
type Header struct {
	FIN     bool
	RSV1    bool
	RSV2    bool
	RSV3    bool
	Opcode  Opcode
	Masked  bool
	MaskKey [4]byte // masking key; meaningful only when Masked is true
	Length  int64   // payload length in bytes
}

// IsControl reports whether the opcode is in the control class (high bit
// set: 0x8-0xF). Reserved control opcodes 0xB-0xF are still "control" per
// RFC 6455 §5.5's class split; use IsReserved to reject them.
func (o Opcode) IsControl() bool { return o&0x8 != 0 }

// IsData reports whether the opcode is one of the three defined data
// opcodes: continuation, text, or binary.
func (o Opcode) IsData() bool { return o <= OpBinary }

// IsReserved reports whether the opcode is reserved/undefined
// (0x3-0x7, 0xB-0xF — RFC 6455 §5.2).
func (o Opcode) IsReserved() bool {
	switch o {
	case OpContinuation, OpText, OpBinary, OpClose, OpPing, OpPong:
		return false
	}
	return true
}

// RSV returns the header's RSV bits in their byte-0 wire positions
// (a subset of RSV1Bit|RSV2Bit|RSV3Bit).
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

// ValidateRSV returns ErrUnexpectedRSV if h carries an RSV bit outside
// allowed (a mask of RSV1Bit/RSV2Bit/RSV3Bit; pass 0 when no extension is
// negotiated). DecodeHeader itself never rejects RSV bits — extension
// negotiation is connection state, so the Conn applies this policy
// (RFC 6455 §5.2). In v1 only RSV1Bit (permessage-deflate, RFC 7692, M3) is
// ever legitimately allowed; no extension defines RSV2/RSV3, so callers must
// not put them in allowed.
func ValidateRSV(h Header, allowed byte) error {
	if h.RSV()&^allowed != 0 {
		return ErrUnexpectedRSV
	}
	return nil
}

// HeaderSize reports the total wire size of a frame header whose first two
// bytes are b0 and b1 (only b1 — mask bit and 7-bit length — affects the
// result). It lets a Conn read loop work incrementally: read 2 bytes, call
// HeaderSize, read the remaining HeaderSize-2 bytes, then hand the whole
// prefix to DecodeHeader.
func HeaderSize(b0, b1 byte) int {
	_ = b0 // size is fully determined by byte 1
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

// DecodeHeader decodes one frame header from the start of buf, returning the
// header and the number of bytes consumed. buf must contain the complete
// header (HeaderSize bytes); otherwise ErrShortHeader is returned.
//
// Validation performed here (all sentinel errors): reserved opcodes,
// fragmented control frames, control payloads >125, non-minimal length
// encodings, and 64-bit lengths with the high bit set. RSV bits are exposed,
// never rejected — see ValidateRSV.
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
		// len7 of 126/127 announces an extended length, i.e. >125 declared.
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
		if v <= MaxControlPayload { // <126 fits in the 7-bit form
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
		if v <= 65535 { // fits in the 16-bit form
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

// EncodeHeader writes h to the start of buf using the minimal length
// encoding and returns the number of bytes written. buf must have room for
// the encoded header (MaxHeaderSize always suffices). The same protocol
// rules enforced by DecodeHeader are enforced here so an invalid header can
// never be put on the wire.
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

// IsValidReceivedCloseCode reports whether code is permitted in a RECEIVED
// Close frame.
//
// Derived from RFC 6455 §7.4 plus the IANA WebSocket Close Code Number
// registry:
//
//	valid:   1000-1003, 1007-1013, 3000-3999 (IANA-registerable, taken as
//	         valid without consulting the registry per §7.4.2), 4000-4999
//	         (private use)
//	invalid: <1000 (unused range), 1004 (reserved, meaning unassigned),
//	         1005/1006/1015 (reserved for local result reporting; MUST NOT
//	         be set in a Close frame on the wire), 1014 and 1016-2999
//	         (reserved for this/future protocol revisions), >=5000 (outside
//	         every range §7.4.2 defines)
//
// 1012 (Service Restart) and 1013 (Try Again Later) postdate RFC 6455 §7.4.1
// but are IANA-registered AND accepted by gorilla v1.5.3 (probe-pinned), so
// maws accepts them. 1014 (Bad Gateway) is also IANA-registered but gorilla
// v1.5.3 REJECTS it ("bad close code 1014") — its table predates the
// registration. As a byte-compatible drop-in (SPEC claim 1, Hyrum's law),
// maws matches gorilla and rejects 1014: a migrating user must see
// identical close-handling, and no conformance test (Autobahn predates 1014)
// requires accepting it. Pinned by TestProbeReadCloseCodeValiditySet.
func IsValidReceivedCloseCode(code int) bool {
	return (code >= 1000 && code <= 1003) ||
		(code >= 1007 && code <= 1013) ||
		(code >= 3000 && code <= 4999)
}

// ParseClose parses the payload of a Close frame (RFC 6455 §5.5.1).
//
// An empty payload carries no status code: ParseClose returns
// (CloseNoStatusReceived, nil, nil). A payload of length 1 cannot hold the
// 2-byte status code and yields ErrClosePayloadLength. Otherwise the code is
// the first 2 bytes big-endian and the reason is the rest, which must be
// valid UTF-8 (checked with the stdlib validator; the incremental validator
// in internal/utf8x is for fragmented text messages, not needed here).
//
// reason aliases p — it is not copied. ParseClose does not judge the code's
// wire-validity; callers apply IsValidReceivedCloseCode.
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
