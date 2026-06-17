// Spec-driven tests for the frame-header codec. Every test traces to an
// S1.1 acceptance criterion (RFC 6455 §5.2/§5.5/§7.4 + IANA close codes).
package frame_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/nickeodash/maws/internal/frame"
)

// --- Criterion 1: opcode constants -----------------------------------------

func TestOpcodeConstants(t *testing.T) {
	want := map[frame.Opcode]byte{
		frame.OpContinuation: 0x0,
		frame.OpText:         0x1,
		frame.OpBinary:       0x2,
		frame.OpClose:        0x8,
		frame.OpPing:         0x9,
		frame.OpPong:         0xA,
	}
	for op, val := range want {
		if byte(op) != val {
			t.Errorf("opcode constant = %#x, want %#x", byte(op), val)
		}
	}
}

func TestOpcodeClassification(t *testing.T) {
	for op := frame.Opcode(0); op <= 0xF; op++ {
		wantControl := op&0x8 != 0
		if got := op.IsControl(); got != wantControl {
			t.Errorf("Opcode(%#x).IsControl() = %v, want %v", byte(op), got, wantControl)
		}
		wantData := op == frame.OpContinuation || op == frame.OpText || op == frame.OpBinary
		if got := op.IsData(); got != wantData {
			t.Errorf("Opcode(%#x).IsData() = %v, want %v", byte(op), got, wantData)
		}
		wantReserved := (op >= 0x3 && op <= 0x7) || (op >= 0xB && op <= 0xF)
		if got := op.IsReserved(); got != wantReserved {
			t.Errorf("Opcode(%#x).IsReserved() = %v, want %v", byte(op), got, wantReserved)
		}
	}
}

// --- Criterion 2: round-trip across all header shapes ----------------------

var allOpcodes = []frame.Opcode{
	frame.OpContinuation, frame.OpText, frame.OpBinary,
	frame.OpClose, frame.OpPing, frame.OpPong,
}

// Boundary lengths from the acceptance criteria plus interior 16/64-bit values.
var boundaryLengths = []int64{0, 1, 125, 126, 127, 65535, 65536, 1 << 20, 1<<62 + 12345}

func TestRoundTripAllShapes(t *testing.T) {
	rsvCombos := []struct{ r1, r2, r3 bool }{
		{false, false, false},
		{true, false, false},
		{false, true, false},
		{false, false, true},
		{true, true, true},
	}
	count := 0
	for _, op := range allOpcodes {
		for _, fin := range []bool{true, false} {
			for _, masked := range []bool{true, false} {
				for _, rsv := range rsvCombos {
					for _, length := range boundaryLengths {
						if op.IsControl() && (!fin || length > frame.MaxControlPayload) {
							continue // invalid by construction; covered by error tests
						}
						h := frame.Header{
							FIN: fin, RSV1: rsv.r1, RSV2: rsv.r2, RSV3: rsv.r3,
							Opcode: op, Masked: masked, Length: length,
						}
						if masked {
							h.MaskKey = [4]byte{0xDE, 0xAD, 0xBE, 0xEF}
						}
						var buf [frame.MaxHeaderSize]byte
						n, err := frame.EncodeHeader(buf[:], h)
						if err != nil {
							t.Fatalf("EncodeHeader(%+v) error: %v", h, err)
						}
						if hs := frame.HeaderSize(buf[0], buf[1]); hs != n {
							t.Fatalf("HeaderSize = %d, want encoded size %d (h=%+v)", hs, n, h)
						}
						got, m, err := frame.DecodeHeader(buf[:n])
						if err != nil {
							t.Fatalf("DecodeHeader error: %v (h=%+v wire=%x)", err, h, buf[:n])
						}
						if m != n {
							t.Fatalf("DecodeHeader consumed %d, want %d (h=%+v)", m, n, h)
						}
						if got != h {
							t.Fatalf("round-trip mismatch:\n got %+v\nwant %+v\nwire %x", got, h, buf[:n])
						}
						count++
					}
				}
			}
		}
	}
	if count == 0 {
		t.Fatal("no round-trip cases executed")
	}
}

// Known wire vectors guard byte layout and endianness against circular
// encode/decode bugs.
func TestKnownWireVectors(t *testing.T) {
	cases := []struct {
		name string
		h    frame.Header
		wire []byte
	}{
		{"fin text len5", frame.Header{FIN: true, Opcode: frame.OpText, Length: 5},
			[]byte{0x81, 0x05}},
		{"nonfin text len0", frame.Header{Opcode: frame.OpText},
			[]byte{0x01, 0x00}},
		{"continuation fin", frame.Header{FIN: true, Opcode: frame.OpContinuation, Length: 125},
			[]byte{0x80, 0x7D}},
		{"rsv1 text", frame.Header{FIN: true, RSV1: true, Opcode: frame.OpText, Length: 1},
			[]byte{0xC1, 0x01}},
		{"rsv2 rsv3 binary", frame.Header{FIN: true, RSV2: true, RSV3: true, Opcode: frame.OpBinary, Length: 1},
			[]byte{0xB2, 0x01}},
		{"16-bit min", frame.Header{FIN: true, Opcode: frame.OpBinary, Length: 126},
			[]byte{0x82, 0x7E, 0x00, 0x7E}},
		{"16-bit max", frame.Header{FIN: true, Opcode: frame.OpBinary, Length: 65535},
			[]byte{0x82, 0x7E, 0xFF, 0xFF}},
		{"64-bit min", frame.Header{FIN: true, Opcode: frame.OpBinary, Length: 65536},
			[]byte{0x82, 0x7F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00}},
		{"masked close", frame.Header{FIN: true, Opcode: frame.OpClose, Masked: true,
			MaskKey: [4]byte{0x11, 0x22, 0x33, 0x44}, Length: 2},
			[]byte{0x88, 0x82, 0x11, 0x22, 0x33, 0x44}},
		{"masked ping len125", frame.Header{FIN: true, Opcode: frame.OpPing, Masked: true,
			MaskKey: [4]byte{0xAA, 0xBB, 0xCC, 0xDD}, Length: 125},
			[]byte{0x89, 0xFD, 0xAA, 0xBB, 0xCC, 0xDD}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf [frame.MaxHeaderSize]byte
			n, err := frame.EncodeHeader(buf[:], tc.h)
			if err != nil {
				t.Fatalf("EncodeHeader: %v", err)
			}
			if !bytes.Equal(buf[:n], tc.wire) {
				t.Fatalf("encoded %x, want %x", buf[:n], tc.wire)
			}
			got, m, err := frame.DecodeHeader(tc.wire)
			if err != nil || m != len(tc.wire) || got != tc.h {
				t.Fatalf("decode = (%+v, %d, %v), want (%+v, %d, nil)",
					got, m, err, tc.h, len(tc.wire))
			}
		})
	}
}

// HeaderSize lets a read loop learn, from the first 2 bytes alone, how many
// header bytes follow (criterion 2, incremental decode).
func TestHeaderSizeIncremental(t *testing.T) {
	cases := []struct {
		b0, b1 byte
		want   int
	}{
		{0x81, 0x00, 2},        // 7-bit len, unmasked
		{0x81, 0x7D, 2},        // 7-bit len 125, unmasked
		{0x81, 0x80, 6},        // 7-bit len, masked
		{0x81, 0x7E, 4},        // 16-bit len, unmasked
		{0x81, 0xFE, 8},        // 16-bit len, masked
		{0x81, 0x7F, 10},       // 64-bit len, unmasked
		{0x81, 0xFF, 14},       // 64-bit len, masked == MaxHeaderSize
		{0x00, 0xFF, 14},       // b0 must not affect the size
		{0xFF, 0x80 | 0x05, 6}, // masked 7-bit
	}
	for _, tc := range cases {
		if got := frame.HeaderSize(tc.b0, tc.b1); got != tc.want {
			t.Errorf("HeaderSize(%#x, %#x) = %d, want %d", tc.b0, tc.b1, got, tc.want)
		}
	}
	// DecodeHeader on a prefix shorter than HeaderSize must report ErrShortHeader,
	// never mis-parse.
	full := []byte{0x82, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 1, 2, 3, 4}
	for cut := 0; cut < len(full); cut++ {
		if _, _, err := frame.DecodeHeader(full[:cut]); !errors.Is(err, frame.ErrShortHeader) {
			t.Errorf("DecodeHeader(prefix %d) error = %v, want ErrShortHeader", cut, err)
		}
	}
	if _, _, err := frame.DecodeHeader(full); err != nil {
		t.Errorf("DecodeHeader(full) error = %v, want nil", err)
	}
}

// --- Criterion 3: decode validation with preallocated sentinels ------------

func TestDecodeErrors(t *testing.T) {
	cases := []struct {
		name string
		wire []byte
		want error
	}{
		{"fragmented close", []byte{0x08, 0x00}, frame.ErrFragmentedControl},
		{"fragmented ping", []byte{0x09, 0x00}, frame.ErrFragmentedControl},
		{"fragmented pong", []byte{0x0A, 0x00}, frame.ErrFragmentedControl},
		{"control len 126 marker", []byte{0x88, 0x7E, 0x00, 0x80}, frame.ErrControlLength},
		{"control len 127 marker", []byte{0x89, 0x7F, 0, 0, 0, 0, 0, 1, 0, 0}, frame.ErrControlLength},
		{"16-bit non-minimal 0", []byte{0x81, 0x7E, 0x00, 0x00}, frame.ErrNonMinimalLength},
		{"16-bit non-minimal 125", []byte{0x81, 0x7E, 0x00, 0x7D}, frame.ErrNonMinimalLength},
		{"64-bit non-minimal 0", []byte{0x81, 0x7F, 0, 0, 0, 0, 0, 0, 0, 0}, frame.ErrNonMinimalLength},
		{"64-bit non-minimal 65535", []byte{0x81, 0x7F, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF}, frame.ErrNonMinimalLength},
		{"64-bit high bit", []byte{0x81, 0x7F, 0x80, 0, 0, 0, 0, 0, 0, 0}, frame.ErrLengthHighBit},
		{"64-bit all ones", []byte{0x81, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, frame.ErrLengthHighBit},
		{"empty", nil, frame.ErrShortHeader},
		{"one byte", []byte{0x81}, frame.ErrShortHeader},
	}
	// Reserved opcodes 0x3-0x7 and 0xB-0xF, FIN set so only the opcode is at fault.
	for op := byte(0x3); op <= 0x7; op++ {
		cases = append(cases, struct {
			name string
			wire []byte
			want error
		}{fmt.Sprintf("reserved data opcode %#x", op), []byte{0x80 | op, 0x00}, frame.ErrReservedOpcode})
	}
	for op := byte(0xB); op <= 0xF; op++ {
		cases = append(cases, struct {
			name string
			wire []byte
			want error
		}{fmt.Sprintf("reserved control opcode %#x", op), []byte{0x80 | op, 0x00}, frame.ErrReservedOpcode})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := frame.DecodeHeader(tc.wire)
			if err != tc.want { // identity: sentinels must be preallocated singletons
				t.Fatalf("DecodeHeader(%x) error = %v, want sentinel %v", tc.wire, err, tc.want)
			}
		})
	}
}

func TestEncodeErrors(t *testing.T) {
	small := make([]byte, frame.MaxHeaderSize)
	cases := []struct {
		name string
		buf  []byte
		h    frame.Header
		want error
	}{
		{"fragmented control", small,
			frame.Header{Opcode: frame.OpPing}, frame.ErrFragmentedControl},
		{"control payload 126", small,
			frame.Header{FIN: true, Opcode: frame.OpClose, Length: 126}, frame.ErrControlLength},
		{"reserved opcode", small,
			frame.Header{FIN: true, Opcode: 0x3, Length: 1}, frame.ErrReservedOpcode},
		{"negative length", small,
			frame.Header{FIN: true, Opcode: frame.OpBinary, Length: -1}, frame.ErrInvalidLength},
		{"short buffer 7-bit", make([]byte, 1),
			frame.Header{FIN: true, Opcode: frame.OpText, Length: 5}, frame.ErrShortBuffer},
		{"short buffer 64-bit masked", make([]byte, 13),
			frame.Header{FIN: true, Opcode: frame.OpBinary, Masked: true, Length: 1 << 20}, frame.ErrShortBuffer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, err := frame.EncodeHeader(tc.buf, tc.h)
			if err != tc.want || n != 0 {
				t.Fatalf("EncodeHeader = (%d, %v), want (0, %v)", n, err, tc.want)
			}
		})
	}
}

// --- Criterion 4: RSV policy stays with the caller --------------------------

func TestDecodeExposesRSVWithoutRejecting(t *testing.T) {
	// All three RSV bits set on a text frame: DecodeHeader must succeed
	// (permessage-deflate arrives in M3; policy belongs to the Conn).
	h, _, err := frame.DecodeHeader([]byte{0xF1, 0x00})
	if err != nil {
		t.Fatalf("DecodeHeader rejected RSV bits: %v", err)
	}
	if !h.RSV1 || !h.RSV2 || !h.RSV3 {
		t.Fatalf("RSV bits not exposed: %+v", h)
	}
	if got := h.RSV(); got != frame.RSV1Bit|frame.RSV2Bit|frame.RSV3Bit {
		t.Fatalf("h.RSV() = %#x, want %#x", got, frame.RSV1Bit|frame.RSV2Bit|frame.RSV3Bit)
	}
	// RSV on control frames decodes too; rejection is the caller's job.
	if _, _, err := frame.DecodeHeader([]byte{0xC8, 0x00}); err != nil {
		t.Fatalf("DecodeHeader rejected RSV on control frame: %v", err)
	}
}

func TestValidateRSV(t *testing.T) {
	mk := func(r1, r2, r3 bool) frame.Header {
		return frame.Header{FIN: true, Opcode: frame.OpText, RSV1: r1, RSV2: r2, RSV3: r3}
	}
	cases := []struct {
		name    string
		h       frame.Header
		allowed byte
		wantErr bool
	}{
		{"no rsv, none allowed", mk(false, false, false), 0, false},
		{"rsv1, none allowed", mk(true, false, false), 0, true},
		{"rsv2, none allowed", mk(false, true, false), 0, true},
		{"rsv3, none allowed", mk(false, false, true), 0, true},
		{"rsv1, rsv1 allowed", mk(true, false, false), frame.RSV1Bit, false},
		{"rsv2, rsv1 allowed", mk(false, true, false), frame.RSV1Bit, true},
		{"rsv3, rsv1 allowed", mk(false, false, true), frame.RSV1Bit, true},
		{"rsv1+rsv2, rsv1 allowed", mk(true, true, false), frame.RSV1Bit, true},
		{"none, rsv1 allowed", mk(false, false, false), frame.RSV1Bit, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := frame.ValidateRSV(tc.h, tc.allowed)
			if tc.wantErr && err != frame.ErrUnexpectedRSV {
				t.Fatalf("ValidateRSV = %v, want ErrUnexpectedRSV", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("ValidateRSV = %v, want nil", err)
			}
		})
	}
}

// --- Criterion 5: close-code rules ------------------------------------------

func TestIsValidReceivedCloseCode(t *testing.T) {
	valid := []int{1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011,
		1012, 1013, // IANA-registered post-RFC, accepted by gorilla; see frame.go comment
		3000, 3500, 3999, 4000, 4500, 4999}
	invalid := []int{-1, 0, 1, 999, 1004, 1005, 1006,
		1014, // IANA-registered (Bad Gateway) but gorilla v1.5.3 rejects it — drop-in parity
		1015, 1016, 1017, 1999, 2000, 2999, 5000, 5001, 65535}
	for _, c := range valid {
		if !frame.IsValidReceivedCloseCode(c) {
			t.Errorf("IsValidReceivedCloseCode(%d) = false, want true", c)
		}
	}
	for _, c := range invalid {
		if frame.IsValidReceivedCloseCode(c) {
			t.Errorf("IsValidReceivedCloseCode(%d) = true, want false", c)
		}
	}
}

func TestParseClose(t *testing.T) {
	t.Run("empty payload means no status", func(t *testing.T) {
		code, reason, err := frame.ParseClose(nil)
		if err != nil || code != frame.CloseNoStatusReceived || len(reason) != 0 {
			t.Fatalf("ParseClose(nil) = (%d, %q, %v), want (%d, \"\", nil)",
				code, reason, err, frame.CloseNoStatusReceived)
		}
	})
	t.Run("length 1 invalid", func(t *testing.T) {
		_, _, err := frame.ParseClose([]byte{0x03})
		if err != frame.ErrClosePayloadLength {
			t.Fatalf("error = %v, want ErrClosePayloadLength", err)
		}
	})
	t.Run("code big-endian no reason", func(t *testing.T) {
		code, reason, err := frame.ParseClose([]byte{0x03, 0xE8}) // 1000
		if err != nil || code != 1000 || len(reason) != 0 {
			t.Fatalf("= (%d, %q, %v), want (1000, \"\", nil)", code, reason, err)
		}
	})
	t.Run("byte order is big-endian", func(t *testing.T) {
		code, _, err := frame.ParseClose([]byte{0x0F, 0xA0}) // 4000, not 41 ... little-endian would give 40975
		if err != nil || code != 4000 {
			t.Fatalf("code = %d (err %v), want 4000", code, err)
		}
	})
	t.Run("ascii reason", func(t *testing.T) {
		code, reason, err := frame.ParseClose([]byte{0x03, 0xE9, 'b', 'y', 'e'})
		if err != nil || code != 1001 || string(reason) != "bye" {
			t.Fatalf("= (%d, %q, %v), want (1001, \"bye\", nil)", code, reason, err)
		}
	})
	t.Run("multibyte utf8 reason", func(t *testing.T) {
		payload := append([]byte{0x03, 0xEA}, []byte("héllo, 世界")...)
		code, reason, err := frame.ParseClose(payload)
		if err != nil || code != 1002 || string(reason) != "héllo, 世界" {
			t.Fatalf("= (%d, %q, %v), want (1002, ..., nil)", code, reason, err)
		}
	})
	t.Run("invalid utf8 reason", func(t *testing.T) {
		_, _, err := frame.ParseClose([]byte{0x03, 0xE8, 0xFF, 0xFE, 0xFD})
		if err != frame.ErrCloseReasonUTF8 {
			t.Fatalf("error = %v, want ErrCloseReasonUTF8", err)
		}
	})
	t.Run("truncated utf8 at end invalid", func(t *testing.T) {
		_, _, err := frame.ParseClose([]byte{0x03, 0xE8, 0xE4, 0xB8}) // first 2 bytes of 世
		if err != frame.ErrCloseReasonUTF8 {
			t.Fatalf("error = %v, want ErrCloseReasonUTF8", err)
		}
	})
}

// --- Criterion 2/3: zero allocations on every path --------------------------

// Package-level sinks defeat dead-code elimination inside AllocsPerRun.
var (
	sinkHeader frame.Header
	sinkInt    int
	sinkBool   bool
	sinkErr    error
)

func TestZeroAllocs(t *testing.T) {
	encSmall := frame.Header{FIN: true, Opcode: frame.OpText, Length: 125}
	encBig := frame.Header{
		FIN: true, RSV1: true, Opcode: frame.OpBinary, Masked: true,
		MaskKey: [4]byte{1, 2, 3, 4}, Length: 1 << 33,
	}
	var buf [frame.MaxHeaderSize]byte
	wireSmall := []byte{0x81, 0x7D}
	wireBig := []byte{0xC2, 0xFF, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 1, 2, 3, 4}
	wireBad := []byte{0x81, 0x7E, 0x00, 0x10} // non-minimal: error path must not allocate either
	closePayload := []byte{0x03, 0xE8, 'g', 'o', 'i', 'n', 'g'}

	cases := []struct {
		name string
		fn   func()
	}{
		{"EncodeHeader small", func() { sinkInt, sinkErr = frame.EncodeHeader(buf[:], encSmall) }},
		{"EncodeHeader masked 64-bit", func() { sinkInt, sinkErr = frame.EncodeHeader(buf[:], encBig) }},
		{"DecodeHeader small", func() { sinkHeader, sinkInt, sinkErr = frame.DecodeHeader(wireSmall) }},
		{"DecodeHeader masked 64-bit", func() { sinkHeader, sinkInt, sinkErr = frame.DecodeHeader(wireBig) }},
		{"DecodeHeader error path", func() { sinkHeader, sinkInt, sinkErr = frame.DecodeHeader(wireBad) }},
		{"HeaderSize", func() { sinkInt = frame.HeaderSize(0x81, 0xFF) }},
		{"ValidateRSV", func() { sinkErr = frame.ValidateRSV(encBig, frame.RSV1Bit) }},
		{"IsValidReceivedCloseCode", func() { sinkBool = frame.IsValidReceivedCloseCode(1011) }},
		{"ParseClose", func() {
			var reason []byte
			sinkInt, reason, sinkErr = frame.ParseClose(closePayload)
			sinkBool = len(reason) > 0
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if allocs := testing.AllocsPerRun(1000, tc.fn); allocs != 0 {
				t.Errorf("%s: %v allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}

// Round-trip under AllocsPerRun: the full encode+decode cycle a Conn loop
// performs per frame stays at 0 allocs/op (criterion 2).
func TestZeroAllocRoundTrip(t *testing.T) {
	h := frame.Header{
		FIN: true, Opcode: frame.OpBinary, Masked: true,
		MaskKey: [4]byte{9, 8, 7, 6}, Length: 70000,
	}
	var buf [frame.MaxHeaderSize]byte
	allocs := testing.AllocsPerRun(1000, func() {
		n, err := frame.EncodeHeader(buf[:], h)
		if err != nil {
			panic(err)
		}
		got, _, err := frame.DecodeHeader(buf[:n])
		if err != nil || got != h {
			panic("round-trip mismatch")
		}
		sinkHeader = got
	})
	if allocs != 0 {
		t.Errorf("encode+decode round trip: %v allocs/op, want 0", allocs)
	}
}
