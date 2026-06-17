// S1.7 — fuzz oracle for the frame-header codec, close-payload parser, and
// masking primitive. Spec-driven: every invariant below traces to the package
// godoc, RFC 6455 §5.2/§5.3/§5.5.1/§7.4, or the IANA close-code registry —
// never to implementation internals.
//
// Oracles:
//
//   - FuzzFrameParser: DecodeHeader never panics; failures are the documented
//     decode sentinels; success implies n ∈ [MinHeaderSize, MaxHeaderSize],
//     n ≤ len(input), HeaderSize agreement, the documented validation
//     guarantees (no reserved opcode, no fragmented control, control ≤ 125,
//     non-negative length), and the decode→encode→decode fixpoint: the
//     re-encoded header round-trips to the identical Header, consumed length,
//     and bytes (decode success ⟹ the input used the minimal encoding, and
//     EncodeHeader is documented to emit the minimal encoding, so the wire
//     form is unique).
//
//   - FuzzParseClose: never panics; exact behavior table from the godoc
//     (empty → (1005, nil, nil); length 1 → ErrClosePayloadLength; else
//     big-endian code + reason aliasing p with no copy, invalid UTF-8 reason
//     → ErrCloseReasonUTF8); IsValidReceivedCloseCode matches the documented
//     RFC 6455 §7.4 / IANA range table. Note: ParseClose succeeding does NOT
//     imply a wire-valid code — the godoc says callers apply
//     IsValidReceivedCloseCode — so the oracle checks the classification, not
//     parse failure, for codes like 999 or 1004.
//
//   - FuzzMask: never panics; output equals the RFC 6455 §5.3 reference
//     transform (b[i] ^= key[(pos+i)&3]); masking twice restores the input
//     (involution); returned offset is (pos+len(b))&3; chunked masking with
//     the chained offset equals one-shot masking (the documented contract);
//     bytes outside the slice are untouched (proved with a padded backing
//     array).
package frame_test

import (
	"bytes"
	"testing"
	"unicode/utf8"

	"github.com/nickeodash/maws/internal/frame"
)

// fullHeader14 is a complete 14-byte header (the maximum size): FIN binary,
// masked, 64-bit length (1<<62)|1, mask key DE AD BE EF. Every strict prefix
// of it must yield ErrShortHeader.
var fullHeader14 = []byte{
	0x82, 0xFF,
	0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01,
	0xDE, 0xAD, 0xBE, 0xEF,
}

func FuzzFrameParser(f *testing.F) {
	// Empty and single-byte inputs.
	f.Add([]byte{})
	f.Add([]byte{0x81})
	f.Add([]byte{0x00})

	// Minimal 2-byte frames for every opcode 0x0-0xF: FIN, non-FIN, and a
	// masked variant of each.
	for op := byte(0); op <= 0xF; op++ {
		f.Add([]byte{0x80 | op, 0x00})
		f.Add([]byte{op, 0x00})
		f.Add([]byte{0x80 | op, 0x80, 0xDE, 0xAD, 0xBE, 0xEF})
	}

	// Length encodings 0 / 125 / 126 / 127 at their boundary values,
	// unmasked and masked.
	f.Add([]byte{0x82, 0})                                        // 7-bit 0
	f.Add([]byte{0x82, 125})                                      // 7-bit max
	f.Add([]byte{0x82, 126, 0x00, 0x7E})                          // 16-bit min (126)
	f.Add([]byte{0x82, 126, 0xFF, 0xFF})                          // 16-bit max (65535)
	f.Add([]byte{0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0})              // 64-bit min (65536)
	f.Add([]byte{0x82, 127, 0x40, 0, 0, 0, 0, 0, 0, 0})           // 64-bit 1<<62
	f.Add([]byte{0x82, 0x80 | 125, 0xDE, 0xAD, 0xBE, 0xEF})       // masked 7-bit
	f.Add([]byte{0x82, 0x80 | 126, 0x00, 0x7E, 1, 2, 3, 4})       // masked 16-bit
	f.Add([]byte{0x82, 0xFF, 0, 0, 0, 0, 0, 1, 0, 0, 1, 2, 3, 4}) // masked 64-bit
	f.Add([]byte{0x89, 125})                                      // control at the 125 limit
	f.Add([]byte{0x89, 126, 0x00, 0x7E})                          // control announcing extended length
	f.Add([]byte{0x09, 0x00})                                     // fragmented control

	// Non-minimal encodings (must be rejected).
	f.Add([]byte{0x82, 126, 0x00, 0x00})                   // 16-bit 0
	f.Add([]byte{0x82, 126, 0x00, 0x7D})                   // 16-bit 125
	f.Add([]byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0, 0})       // 64-bit 0
	f.Add([]byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF}) // 64-bit 65535

	// 64-bit length with the high bit set (must be rejected).
	f.Add([]byte{0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 1})

	// Truncated headers at every prefix length of a maximal 14-byte header.
	for i := 1; i <= len(fullHeader14); i++ {
		f.Add(append([]byte(nil), fullHeader14[:i]...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) >= frame.MinHeaderSize {
			// HeaderSize is total wire size, bounded by the constants, and
			// per its godoc depends only on byte 1.
			hs := frame.HeaderSize(data[0], data[1])
			if hs < frame.MinHeaderSize || hs > frame.MaxHeaderSize {
				t.Fatalf("HeaderSize(%#x, %#x) = %d, outside [%d, %d]",
					data[0], data[1], hs, frame.MinHeaderSize, frame.MaxHeaderSize)
			}
			if got := frame.HeaderSize(^data[0], data[1]); got != hs {
				t.Fatalf("HeaderSize depends on b0: (%#x,%#x)=%d vs (%#x,%#x)=%d",
					data[0], data[1], hs, ^data[0], data[1], got)
			}
		}

		h, n, err := frame.DecodeHeader(data)
		if err != nil {
			// The package documents that decode paths return only the
			// preallocated sentinels, and DecodeHeader's godoc lists exactly
			// these failure conditions.
			switch err {
			case frame.ErrShortHeader, frame.ErrReservedOpcode,
				frame.ErrFragmentedControl, frame.ErrControlLength,
				frame.ErrNonMinimalLength, frame.ErrLengthHighBit:
			default:
				t.Fatalf("DecodeHeader(% x) returned undocumented error %v", data, err)
			}
			return
		}

		// AC1(a): consumed length is in [MinHeaderSize, MaxHeaderSize] and
		// never exceeds the input.
		if n < frame.MinHeaderSize || n > frame.MaxHeaderSize {
			t.Fatalf("DecodeHeader(% x) consumed %d, outside [%d, %d]",
				data, n, frame.MinHeaderSize, frame.MaxHeaderSize)
		}
		if n > len(data) {
			t.Fatalf("DecodeHeader(% x) consumed %d > len(input) %d", data, n, len(data))
		}

		// AC1(b): HeaderSize agrees with the actual consumed length.
		if hs := frame.HeaderSize(data[0], data[1]); hs != n {
			t.Fatalf("HeaderSize(%#x, %#x) = %d, DecodeHeader consumed %d",
				data[0], data[1], hs, n)
		}

		// Documented validation guarantees of a successful decode.
		if h.Opcode.IsReserved() {
			t.Fatalf("DecodeHeader(% x) accepted reserved opcode %#x", data, byte(h.Opcode))
		}
		if h.Length < 0 {
			t.Fatalf("DecodeHeader(% x) produced negative length %d", data, h.Length)
		}
		if h.Opcode.IsControl() {
			if !h.FIN {
				t.Fatalf("DecodeHeader(% x) accepted fragmented control frame", data)
			}
			if h.Length > frame.MaxControlPayload {
				t.Fatalf("DecodeHeader(% x) accepted control payload length %d > %d",
					data, h.Length, frame.MaxControlPayload)
			}
		}

		// AC1(c): decode → encode → decode fixpoint.
		var buf [frame.MaxHeaderSize]byte
		n2, err2 := frame.EncodeHeader(buf[:], h)
		if err2 != nil {
			t.Fatalf("EncodeHeader rejected a successfully decoded header %+v: %v", h, err2)
		}
		if n2 != n {
			t.Fatalf("re-encode of %+v wrote %d bytes, decode consumed %d", h, n2, n)
		}
		// Decode success ⟹ the input used the minimal encoding, and
		// EncodeHeader emits the minimal encoding, so the bytes are unique.
		if !bytes.Equal(buf[:n2], data[:n]) {
			t.Fatalf("re-encode of %+v = % x, want original prefix % x", h, buf[:n2], data[:n])
		}
		h2, n3, err3 := frame.DecodeHeader(buf[:n2])
		if err3 != nil {
			t.Fatalf("re-decode of % x failed: %v", buf[:n2], err3)
		}
		if n3 != n || h2 != h {
			t.Fatalf("fixpoint violated: got (%+v, %d), want (%+v, %d)", h2, n3, h, n)
		}
	})
}

func FuzzParseClose(f *testing.F) {
	f.Add([]byte{})                          // empty: no status code
	f.Add([]byte{0x03})                      // 1 byte: cannot hold a code
	f.Add([]byte{0x03, 0xE8})                // 1000, no reason
	f.Add([]byte{0x03, 0xE8, 'b', 'y', 'e'}) // valid code + reason
	f.Add([]byte{0x03, 0xE8, 0xFF, 0xFE})    // invalid-UTF-8 reason
	f.Add([]byte{0x03, 0xE7})                // 999  (below every valid range)
	f.Add([]byte{0x03, 0xEC})                // 1004 (reserved)
	f.Add([]byte{0x03, 0xED})                // 1005 (must not appear on the wire)
	f.Add([]byte{0x03, 0xEE})                // 1006 (must not appear on the wire)
	f.Add([]byte{0x03, 0xF7})                // 1015 (must not appear on the wire)
	f.Add([]byte{0x03, 0xF8})                // 1016 (reserved for future revisions)
	f.Add([]byte{0x0B, 0xB7})                // 2999 (reserved for future revisions)
	f.Add([]byte{0x0B, 0xB8})                // 3000 (IANA-registerable)
	f.Add([]byte{0x13, 0x87})                // 4999 (private use, top)
	f.Add([]byte{0x00, 0x00})                // 0
	f.Add([]byte{0xFF, 0xFF})                // 65535

	f.Fuzz(func(t *testing.T, p []byte) {
		code, reason, err := frame.ParseClose(p)

		switch {
		case len(p) == 0:
			// Empty payload: (CloseNoStatusReceived, nil, nil).
			if err != nil || code != frame.CloseNoStatusReceived || reason != nil {
				t.Fatalf("ParseClose(empty) = (%d, %v, %v), want (%d, nil, nil)",
					code, reason, err, frame.CloseNoStatusReceived)
			}
		case len(p) == 1:
			if err != frame.ErrClosePayloadLength {
				t.Fatalf("ParseClose(1 byte) error = %v, want ErrClosePayloadLength", err)
			}
		default:
			if !utf8.Valid(p[2:]) {
				if err != frame.ErrCloseReasonUTF8 {
					t.Fatalf("ParseClose(% x) error = %v, want ErrCloseReasonUTF8", p, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseClose(% x) failed on a valid payload: %v", p, err)
			}
			// Code is the first 2 bytes big-endian.
			if want := int(p[0])<<8 | int(p[1]); code != want {
				t.Fatalf("ParseClose(% x) code = %d, want %d", p, code, want)
			}
			// The reason aliases p — same backing array, no copy.
			if len(reason) != len(p)-2 {
				t.Fatalf("ParseClose(% x) len(reason) = %d, want %d", p, len(reason), len(p)-2)
			}
			if len(reason) > 0 && &reason[0] != &p[2] {
				t.Fatalf("ParseClose(% x): reason does not alias the input (copied)", p)
			}
		}

		if err != nil {
			return
		}

		// Wire-validity classification: callers apply IsValidReceivedCloseCode
		// to the parsed code. It must match the documented RFC 6455 §7.4 /
		// IANA table: valid = 1000-1003, 1007-1014, 3000-4999.
		valid := frame.IsValidReceivedCloseCode(code)
		wantValid := (code >= 1000 && code <= 1003) ||
			(code >= 1007 && code <= 1014) ||
			(code >= 3000 && code <= 4999)
		if valid != wantValid {
			t.Fatalf("IsValidReceivedCloseCode(%d) = %v, want %v", code, valid, wantValid)
		}
		// 1005-from-empty must never classify as wire-valid.
		if len(p) == 0 && valid {
			t.Fatalf("IsValidReceivedCloseCode(%d) = true for the no-status sentinel", code)
		}
	})
}

func FuzzMask(f *testing.F) {
	f.Add(byte(0), byte(0), byte(0), byte(0), 0, []byte{}, byte(0))
	f.Add(byte(0xDE), byte(0xAD), byte(0xBE), byte(0xEF), 0, []byte("a"), byte(0))
	f.Add(byte(0x37), byte(0xFA), byte(0x21), byte(0x3D), 1, []byte("Hello"), byte(2))
	f.Add(byte(1), byte(2), byte(3), byte(4), 2, []byte("12345678"), byte(3))  // exactly one word
	f.Add(byte(1), byte(2), byte(3), byte(4), 3, []byte("123456789"), byte(8)) // word + tail
	f.Add(byte(9), byte(8), byte(7), byte(6), 4, bytes.Repeat([]byte{0x5A}, 23), byte(11))
	f.Add(byte(1), byte(2), byte(3), byte(4), -7, bytes.Repeat([]byte{0xC3}, 13), byte(5))
	f.Add(byte(5), byte(6), byte(7), byte(8), int(^uint(0)>>1), []byte{1, 2, 3, 4}, byte(2))

	f.Fuzz(func(t *testing.T, k0, k1, k2, k3 byte, pos int, data []byte, split byte) {
		key := [4]byte{k0, k1, k2, k3}
		wantPos := (pos + len(data)) & 3

		// Place the payload in the middle of a larger backing array so that
		// out-of-slice writes are detectable.
		const pad = 16
		backing := make([]byte, pad+len(data)+pad)
		for i := range backing {
			backing[i] = byte(0xC3 ^ i)
		}
		copy(backing[pad:], data)
		b := backing[pad : pad+len(data) : pad+len(data)]

		// RFC 6455 §5.3 reference transform: octet i is XORed with key octet
		// (pos+i) mod 4.
		want := make([]byte, len(data))
		for i := range data {
			want[i] = data[i] ^ key[(pos+i)&3]
		}

		// Masking matches the reference and reports the chained offset.
		if got := frame.Mask(key, pos, b); got != wantPos {
			t.Fatalf("Mask(key, %d, %d bytes) = %d, want (pos+len)&3 = %d", pos, len(data), got, wantPos)
		}
		if !bytes.Equal(b, want) {
			t.Fatalf("Mask(% x, %d, % x) = % x, want % x (RFC 6455 §5.3 reference)",
				key, pos, data, b, want)
		}

		// Involution: masking again with the same key/pos restores the input.
		if got := frame.Mask(key, pos, b); got != wantPos {
			t.Fatalf("second Mask = %d, want %d", got, wantPos)
		}
		if !bytes.Equal(b, data) {
			t.Fatalf("Mask twice did not restore input: got % x, want % x", b, data)
		}

		// Bytes outside the slice are untouched.
		for i := 0; i < pad; i++ {
			if backing[i] != byte(0xC3^i) {
				t.Fatalf("Mask wrote before the slice at offset %d", i-pad)
			}
			j := pad + len(data) + i
			if backing[j] != byte(0xC3^j) {
				t.Fatalf("Mask wrote after the slice at offset %d", i)
			}
		}

		// Chunked masking with the chained offset equals one-shot masking
		// (the documented continuation contract).
		s := 0
		if len(data) > 0 {
			s = int(split) % (len(data) + 1)
		}
		c := append([]byte(nil), data...)
		mid := frame.Mask(key, pos, c[:s])
		end := frame.Mask(key, mid, c[s:])
		if end != wantPos {
			t.Fatalf("chunked Mask final offset = %d, want %d", end, wantPos)
		}
		if !bytes.Equal(c, want) {
			t.Fatalf("chunked Mask (split %d) = % x, want % x", s, c, want)
		}
	})
}
