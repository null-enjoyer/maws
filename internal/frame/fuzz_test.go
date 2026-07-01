package frame_test

import (
	"bytes"
	"testing"
	"unicode/utf8"

	"github.com/null-enjoyer/maws/internal/frame"
)

var fullHeader14 = []byte{
	0x82, 0xFF,
	0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01,
	0xDE, 0xAD, 0xBE, 0xEF,
}

func FuzzFrameParser(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x81})
	f.Add([]byte{0x00})

	for op := byte(0); op <= 0xF; op++ {
		f.Add([]byte{0x80 | op, 0x00})
		f.Add([]byte{op, 0x00})
		f.Add([]byte{0x80 | op, 0x80, 0xDE, 0xAD, 0xBE, 0xEF})
	}

	f.Add([]byte{0x82, 0})
	f.Add([]byte{0x82, 125})
	f.Add([]byte{0x82, 126, 0x00, 0x7E})
	f.Add([]byte{0x82, 126, 0xFF, 0xFF})
	f.Add([]byte{0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0})
	f.Add([]byte{0x82, 127, 0x40, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0x82, 0x80 | 125, 0xDE, 0xAD, 0xBE, 0xEF})
	f.Add([]byte{0x82, 0x80 | 126, 0x00, 0x7E, 1, 2, 3, 4})
	f.Add([]byte{0x82, 0xFF, 0, 0, 0, 0, 0, 1, 0, 0, 1, 2, 3, 4})
	f.Add([]byte{0x89, 125})
	f.Add([]byte{0x89, 126, 0x00, 0x7E})
	f.Add([]byte{0x09, 0x00})

	f.Add([]byte{0x82, 126, 0x00, 0x00})
	f.Add([]byte{0x82, 126, 0x00, 0x7D})
	f.Add([]byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF})

	f.Add([]byte{0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 1})

	for i := 1; i <= len(fullHeader14); i++ {
		f.Add(append([]byte(nil), fullHeader14[:i]...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) >= frame.MinHeaderSize {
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
			switch err {
			case frame.ErrShortHeader, frame.ErrReservedOpcode,
				frame.ErrFragmentedControl, frame.ErrControlLength,
				frame.ErrNonMinimalLength, frame.ErrLengthHighBit:
			default:
				t.Fatalf("DecodeHeader(% x) returned undocumented error %v", data, err)
			}
			return
		}

		if n < frame.MinHeaderSize || n > frame.MaxHeaderSize {
			t.Fatalf("DecodeHeader(% x) consumed %d, outside [%d, %d]",
				data, n, frame.MinHeaderSize, frame.MaxHeaderSize)
		}
		if n > len(data) {
			t.Fatalf("DecodeHeader(% x) consumed %d > len(input) %d", data, n, len(data))
		}

		if hs := frame.HeaderSize(data[0], data[1]); hs != n {
			t.Fatalf("HeaderSize(%#x, %#x) = %d, DecodeHeader consumed %d",
				data[0], data[1], hs, n)
		}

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

		var buf [frame.MaxHeaderSize]byte
		n2, err2 := frame.EncodeHeader(buf[:], h)
		if err2 != nil {
			t.Fatalf("EncodeHeader rejected a successfully decoded header %+v: %v", h, err2)
		}
		if n2 != n {
			t.Fatalf("re-encode of %+v wrote %d bytes, decode consumed %d", h, n2, n)
		}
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
	f.Add([]byte{})
	f.Add([]byte{0x03})
	f.Add([]byte{0x03, 0xE8})
	f.Add([]byte{0x03, 0xE8, 'b', 'y', 'e'})
	f.Add([]byte{0x03, 0xE8, 0xFF, 0xFE})
	f.Add([]byte{0x03, 0xE7})
	f.Add([]byte{0x03, 0xEC})
	f.Add([]byte{0x03, 0xED})
	f.Add([]byte{0x03, 0xEE})
	f.Add([]byte{0x03, 0xF7})
	f.Add([]byte{0x03, 0xF8})
	f.Add([]byte{0x0B, 0xB7})
	f.Add([]byte{0x0B, 0xB8})
	f.Add([]byte{0x13, 0x87})
	f.Add([]byte{0x00, 0x00})
	f.Add([]byte{0xFF, 0xFF})

	f.Fuzz(func(t *testing.T, p []byte) {
		code, reason, err := frame.ParseClose(p)

		switch {
		case len(p) == 0:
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
			if want := int(p[0])<<8 | int(p[1]); code != want {
				t.Fatalf("ParseClose(% x) code = %d, want %d", p, code, want)
			}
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

		valid := frame.IsValidReceivedCloseCode(code)
		wantValid := (code >= 1000 && code <= 1003) ||
			(code >= 1007 && code <= 1014) ||
			(code >= 3000 && code <= 4999)
		if valid != wantValid {
			t.Fatalf("IsValidReceivedCloseCode(%d) = %v, want %v", code, valid, wantValid)
		}
		if len(p) == 0 && valid {
			t.Fatalf("IsValidReceivedCloseCode(%d) = true for the no-status sentinel", code)
		}
	})
}

func FuzzMask(f *testing.F) {
	f.Add(byte(0), byte(0), byte(0), byte(0), 0, []byte{}, byte(0))
	f.Add(byte(0xDE), byte(0xAD), byte(0xBE), byte(0xEF), 0, []byte("a"), byte(0))
	f.Add(byte(0x37), byte(0xFA), byte(0x21), byte(0x3D), 1, []byte("Hello"), byte(2))
	f.Add(byte(1), byte(2), byte(3), byte(4), 2, []byte("12345678"), byte(3))
	f.Add(byte(1), byte(2), byte(3), byte(4), 3, []byte("123456789"), byte(8))
	f.Add(byte(9), byte(8), byte(7), byte(6), 4, bytes.Repeat([]byte{0x5A}, 23), byte(11))
	f.Add(byte(1), byte(2), byte(3), byte(4), -7, bytes.Repeat([]byte{0xC3}, 13), byte(5))
	f.Add(byte(5), byte(6), byte(7), byte(8), int(^uint(0)>>1), []byte{1, 2, 3, 4}, byte(2))

	f.Fuzz(func(t *testing.T, k0, k1, k2, k3 byte, pos int, data []byte, split byte) {
		key := [4]byte{k0, k1, k2, k3}
		wantPos := (pos + len(data)) & 3

		const pad = 16
		backing := make([]byte, pad+len(data)+pad)
		for i := range backing {
			backing[i] = byte(0xC3 ^ i)
		}
		copy(backing[pad:], data)
		b := backing[pad : pad+len(data) : pad+len(data)]

		want := make([]byte, len(data))
		for i := range data {
			want[i] = data[i] ^ key[(pos+i)&3]
		}

		if got := frame.Mask(key, pos, b); got != wantPos {
			t.Fatalf("Mask(key, %d, %d bytes) = %d, want (pos+len)&3 = %d", pos, len(data), got, wantPos)
		}
		if !bytes.Equal(b, want) {
			t.Fatalf("Mask(% x, %d, % x) = % x, want % x (RFC 6455 §5.3 reference)",
				key, pos, data, b, want)
		}

		if got := frame.Mask(key, pos, b); got != wantPos {
			t.Fatalf("second Mask = %d, want %d", got, wantPos)
		}
		if !bytes.Equal(b, data) {
			t.Fatalf("Mask twice did not restore input: got % x, want % x", b, data)
		}

		for i := 0; i < pad; i++ {
			if backing[i] != byte(0xC3^i) {
				t.Fatalf("Mask wrote before the slice at offset %d", i-pad)
			}
			j := pad + len(data) + i
			if backing[j] != byte(0xC3^j) {
				t.Fatalf("Mask wrote after the slice at offset %d", i)
			}
		}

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

		// MaskCopy must be exactly Mask fused with a copy: same output bytes,
		// same returned position, src untouched, chunking equivalent.
		src := append([]byte(nil), data...)
		dst := make([]byte, len(data))
		if got := frame.MaskCopy(key, pos, dst, src); got != wantPos {
			t.Fatalf("MaskCopy(key, %d, %d bytes) = %d, want %d", pos, len(data), got, wantPos)
		}
		if !bytes.Equal(dst, want) {
			t.Fatalf("MaskCopy(% x, %d, % x) = % x, want % x", key, pos, data, dst, want)
		}
		if !bytes.Equal(src, data) {
			t.Fatalf("MaskCopy mutated src: got % x, want % x", src, data)
		}
		dst2 := make([]byte, len(data))
		mid = frame.MaskCopy(key, pos, dst2[:s], src[:s])
		end = frame.MaskCopy(key, mid, dst2[s:], src[s:])
		if end != wantPos {
			t.Fatalf("chunked MaskCopy final offset = %d, want %d", end, wantPos)
		}
		if !bytes.Equal(dst2, want) {
			t.Fatalf("chunked MaskCopy (split %d) = % x, want % x", s, dst2, want)
		}
	})
}
