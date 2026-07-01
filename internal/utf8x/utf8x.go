// Package utf8x provides incremental (streaming) UTF-8 validation via a small
// DFA, allowing a byte stream to be validated across arbitrary chunk boundaries.
package utf8x

import "encoding/binary"

// DFA states. accept means no multi-byte sequence is in progress; tailN expects
// N more continuation bytes; the leadXX states track the first byte following a
// lead byte whose valid range is restricted (to reject overlong encodings and
// UTF-16 surrogates); invalid is the terminal error state.
const (
	accept uint8 = iota
	tail1
	tail2
	tail3
	leadE0
	leadED
	leadF0
	leadF4
	invalid
)

// asciiHighBits has the high bit set in every byte; a little-endian 64-bit word
// ANDed with it is zero iff all 8 bytes are ASCII (< 0x80).
const asciiHighBits = 0x8080808080808080

// Validator incrementally validates a UTF-8 byte stream, retaining partial
// multi-byte sequence state between Feed calls.
type Validator struct {
	state uint8
}

// Feed consumes the next chunk, advancing the DFA. It returns false as soon as
// an invalid byte is seen, after which the Validator remains in the invalid
// state. A true result means the bytes seen so far are valid but may end
// mid-sequence; call Done to confirm the stream ended on a character boundary.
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
				// ASCII fast path: skip 8 bytes at a time while every byte is
				// < 0x80. Only after a clean 8-byte word does the inner loop
				// escalate to 32-byte blocks (four words OR-combined, one test),
				// so short ASCII runs between multibyte characters pay a single
				// word probe while long runs stream at 32 bytes per branch.
				for n-i >= 8 && binary.LittleEndian.Uint64(p[i:])&asciiHighBits == 0 {
					i += 8
					for n-i >= 32 {
						w := binary.LittleEndian.Uint64(p[i:]) |
							binary.LittleEndian.Uint64(p[i+8:]) |
							binary.LittleEndian.Uint64(p[i+16:]) |
							binary.LittleEndian.Uint64(p[i+24:])
						if w&asciiHighBits != 0 {
							break
						}
						i += 32
					}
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
			case 0xE1 <= c && c <= 0xEF:
				st = tail2
			case c == 0xF0:
				st = leadF0
			case c == 0xF4:
				st = leadF4
			case 0xF1 <= c && c <= 0xF3:
				st = tail3
			default:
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
			// After 0xE0 a second byte < 0xA0 would be an overlong 3-byte encoding.
			if c < 0xA0 || 0xBF < c {
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case leadED:
			// After 0xED only 0x80..0x9F is allowed; 0xA0..0xBF would encode a
			// UTF-16 surrogate (U+D800..U+DFFF).
			if c&0xE0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case leadF0:
			// After 0xF0 a second byte < 0x90 would be an overlong 4-byte encoding.
			if c < 0x90 || 0xBF < c {
				v.state = invalid
				return false
			}
			st = tail2
			i++
		case leadF4:
			// After 0xF4 only 0x80..0x8F is allowed; anything higher exceeds U+10FFFF.
			if c&0xF0 != 0x80 {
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

// Done reports whether the stream ended on a complete UTF-8 boundary, i.e. with
// no multi-byte sequence left unfinished.
func (v *Validator) Done() bool {
	return v.state == accept
}

// Reset clears all state, readying the Validator for a new stream.
func (v *Validator) Reset() {
	v.state = accept
}
