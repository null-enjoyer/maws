// Package utf8x provides an incremental, allocation-free strict UTF-8
// validator for WebSocket text messages.
//
// RFC 6455 §8.1 requires text message payloads to be valid UTF-8, and
// §5.4 allows messages to fragment at arbitrary byte boundaries —
// including in the middle of a multi-byte code point — so validation
// state must survive across chunks. A Validator accepts exactly the
// encodings permitted by RFC 3629 §4: surrogate code points
// (U+D800–U+DFFF), overlong encodings, code points above U+10FFFF, and
// stray or misplaced continuation bytes are all rejected.
package utf8x

import "encoding/binary"

// Validator states. The zero state, accept, doubles as "expecting a lead
// byte", which is what makes the zero-value Validator ready for use.
//
// The transitions implement the UTF8-char grammar of RFC 3629 §4:
//
//	UTF8-1    = %x00-7F
//	UTF8-2    = %xC2-DF UTF8-tail
//	UTF8-3    = %xE0 %xA0-BF UTF8-tail / %xE1-EC 2( UTF8-tail ) /
//	            %xED %x80-9F UTF8-tail / %xEE-EF 2( UTF8-tail )
//	UTF8-4    = %xF0 %x90-BF 2( UTF8-tail ) / %xF1-F3 3( UTF8-tail ) /
//	            %xF4 %x80-8F 2( UTF8-tail )
//	UTF8-tail = %x80-BF
const (
	accept  uint8 = iota // expecting a lead byte (or end of stream)
	tail1                // expecting 1 more byte in 80..BF
	tail2                // expecting 2 more bytes in 80..BF
	tail3                // expecting 3 more bytes in 80..BF
	leadE0               // after E0: expecting A0..BF (below A0 is overlong), then 1 tail
	leadED               // after ED: expecting 80..9F (A0..BF is a surrogate), then 1 tail
	leadF0               // after F0: expecting 90..BF (below 90 is overlong), then 2 tails
	leadF4               // after F4: expecting 80..8F (90..BF is above U+10FFFF), then 2 tails
	invalid              // invalid byte sequence seen; sticky until Reset
)

// asciiHighBits masks the high bit of each byte in a 64-bit word; a zero
// result means all eight bytes are ASCII.
const asciiHighBits = 0x8080808080808080

// A Validator incrementally checks that a byte stream is valid UTF-8 as
// defined by RFC 3629, with state that survives arbitrary chunk
// boundaries. The zero value is ready for use. A Validator is not safe
// for concurrent use.
type Validator struct {
	state uint8
}

// Feed validates the next chunk of the stream. It returns false the
// first time the accumulated stream is found to contain an invalid byte
// sequence; detection is fail-fast and does not wait for message end.
// Once invalid, the Validator stays invalid — every later Feed returns
// false — until Reset is called. A true result is not final: a sequence
// may still be left incomplete (check Done at message end). Feed never
// allocates.
func (v *Validator) Feed(p []byte) bool {
	st := v.state
	if st == invalid {
		return false
	}
	i, n := 0, len(p)
	for i < n {
		c := p[i]
		switch st {
		case accept:
			if c < 0x80 {
				i++
				// ASCII fast path: skip 8 bytes at a time while no byte
				// has its high bit set.
				for n-i >= 8 && binary.LittleEndian.Uint64(p[i:])&asciiHighBits == 0 {
					i += 8
				}
				continue
			}
			switch {
			case 0xC2 <= c && c <= 0xDF:
				st = tail1
			case c == 0xE0:
				st = leadE0
			case c == 0xED:
				st = leadED
			case 0xE1 <= c && c <= 0xEF: // E1..EC, EE, EF (ED handled above)
				st = tail2
			case c == 0xF0:
				st = leadF0
			case c == 0xF4:
				st = leadF4
			case 0xF1 <= c && c <= 0xF3:
				st = tail3
			default:
				// 80..BF: stray continuation byte. C0, C1: overlong
				// 2-byte lead. F5..FF: lead above U+10FFFF (or 6455-era
				// 5/6-byte forms). All invalid per RFC 3629.
				v.state = invalid
				return false
			}
			i++
		case tail1:
			if c&0xC0 != 0x80 {
				v.state = invalid
				return false
			}
			st = accept
			i++
		case tail2:
			if c&0xC0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case tail3:
			if c&0xC0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail2
			i++
		case leadE0:
			if c < 0xA0 || 0xBF < c { // A0..BF only; 80..9F would be overlong
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case leadED:
			if c&0xE0 != 0x80 { // 80..9F only; A0..BF encodes U+D800..U+DFFF
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case leadF0:
			if c < 0x90 || 0xBF < c { // 90..BF only; 80..8F would be overlong
				v.state = invalid
				return false
			}
			st = tail2
			i++
		case leadF4:
			if c&0xF0 != 0x80 { // 80..8F only; 90..BF encodes above U+10FFFF
				v.state = invalid
				return false
			}
			st = tail2
			i++
		}
	}
	v.state = st
	return true
}

// Done reports whether the stream consumed so far ends on a code point
// boundary, i.e. no multi-byte sequence is left incomplete. Call it at
// message end: a true result from every Feed plus a true Done means the
// whole message is valid UTF-8. Done returns false on a Validator that
// has gone invalid.
func (v *Validator) Done() bool {
	return v.state == accept
}

// Reset returns the Validator to its initial state, ready to validate a
// new message.
func (v *Validator) Reset() {
	v.state = accept
}
