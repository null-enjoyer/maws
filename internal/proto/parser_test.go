package proto

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/nickeodash/maws/internal/pool"
)

// --- wire encoder (a raw client, masked by default) --------------------------

// wireFrame describes one frame to serialize with full control over every header
// bit, so the tests can build frames the frame codec would refuse to encode.
type wireFrame struct {
	fin     bool
	rsv1    bool
	rsv2    bool
	rsv3    bool
	opcode  byte
	payload []byte
	masked  bool
	lenForm int // 0 = minimal, 16 = force 2-byte length, 64 = force 8-byte length
}

// encode serializes f to wire bytes, masking the payload in place when masked.
func (f wireFrame) encode() []byte {
	b0 := f.opcode & 0x0f
	if f.fin {
		b0 |= 0x80
	}
	if f.rsv1 {
		b0 |= 0x40
	}
	if f.rsv2 {
		b0 |= 0x20
	}
	if f.rsv3 {
		b0 |= 0x10
	}
	out := []byte{b0}
	n := len(f.payload)
	var b1 byte
	if f.masked {
		b1 = 0x80
	}
	form := f.lenForm
	if form == 0 {
		switch {
		case n > 0xFFFF:
			form = 64
		case n > 125:
			form = 16
		default:
			form = 7
		}
	}
	switch form {
	case 7:
		out = append(out, b1|byte(n))
	case 16:
		out = append(out, b1|126)
		var ext [2]byte
		binary.BigEndian.PutUint16(ext[:], uint16(n))
		out = append(out, ext[:]...)
	case 64:
		out = append(out, b1|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		out = append(out, ext[:]...)
	}
	if f.masked {
		key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
		out = append(out, key[:]...)
		for i, c := range f.payload {
			out = append(out, c^key[i&3])
		}
	} else {
		out = append(out, f.payload...)
	}
	return out
}

// mc builds a masked client frame (the common case: the parser is a server).
func mc(fin bool, opcode byte, payload []byte) wireFrame {
	return wireFrame{fin: fin, opcode: opcode, payload: payload, masked: true}
}

const (
	opCont   = 0x0
	opText   = 0x1
	opBinary = 0x2
	opClose  = 0x8
	opPing   = 0x9
	opPong   = 0xA
)

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// deflateBody compresses src into an RFC 7692 §7.2.1 permessage-deflate body (no
// context takeover, sync-flush tail stripped), matching what a client sends.
func deflateBody(src []byte) []byte {
	var buf bytes.Buffer
	fw, _ := flate.NewWriter(&buf, flate.DefaultCompression)
	if len(src) > 0 {
		_, _ = fw.Write(src)
	}
	_ = fw.Flush()
	out := buf.Bytes()
	if n := len(out); n >= 4 && out[n-4] == 0 && out[n-3] == 0 && out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out
}

// --- recording sink + chunked driver -----------------------------------------

type event struct {
	kind string // "msg" | "ctl"
	typ  MessageType
	op   Opcode
	data []byte
}

type recSink struct {
	events  []event
	failOn  int // return an error from the (failOn-1)th callback (0 = never)
	calls   int
	failErr error
}

var errSinkBoom = errors.New("sink boom")

func (s *recSink) Message(typ MessageType, data []byte) error {
	s.calls++
	if s.failOn != 0 && s.calls == s.failOn {
		s.failErr = errSinkBoom
		return errSinkBoom
	}
	s.events = append(s.events, event{kind: "msg", typ: typ, data: append([]byte(nil), data...)})
	return nil
}

func (s *recSink) Control(op Opcode, data []byte) error {
	s.calls++
	if s.failOn != 0 && s.calls == s.failOn {
		s.failErr = errSinkBoom
		return errSinkBoom
	}
	s.events = append(s.events, event{kind: "ctl", op: op, data: append([]byte(nil), data...)})
	return nil
}

// outcome is the observable result of driving the parser over a byte stream: the
// ordered sink events plus the terminal error classified into a comparable form.
type outcome struct {
	events    []event
	protoErr  Status // non-zero if Parse returned a *ProtocolError
	closeCode Status // non-zero if Parse returned a *CloseError
	otherErr  error  // any other error (e.g. a sink error)
}

func (o outcome) String() string {
	return fmt.Sprintf("events=%v protoErr=%d closeCode=%d otherErr=%v", o.events, o.protoErr, o.closeCode, o.otherErr)
}

// drive feeds stream to a fresh Parser split into the given chunks, returning the
// outcome. The stream is copied first because the parser unmasks in place.
func drive(cfg Config, stream []byte, chunks func([]byte) [][]byte) outcome {
	buf := append([]byte(nil), stream...)
	p := NewParser(cfg)
	sink := &recSink{}
	var o outcome
	for _, c := range chunks(buf) {
		_, err := p.Parse(c, sink)
		if err != nil {
			var pe *ProtocolError
			var ce *CloseError
			switch {
			case errors.As(err, &pe):
				o.protoErr = pe.Status
			case errors.As(err, &ce):
				o.closeCode = ce.Code
			default:
				o.otherErr = err
			}
			break
		}
	}
	o.events = sink.events
	return o
}

// chunkers is the set of split strategies every case is run through; the parser
// must produce identical outcomes for all of them (the partial-frame property).
var chunkers = map[string]func([]byte) [][]byte{
	"whole": func(b []byte) [][]byte { return [][]byte{b} },
	"byte": func(b []byte) [][]byte {
		out := make([][]byte, 0, len(b))
		for i := range b {
			out = append(out, b[i:i+1])
		}
		return out
	},
	"size3":  fixedChunker(3),
	"size7":  fixedChunker(7),
	"size64": fixedChunker(64),
	"randA":  randChunker(1),
	"randB":  randChunker(2),
	"randC":  randChunker(99),
}

func fixedChunker(n int) func([]byte) [][]byte {
	return func(b []byte) [][]byte {
		var out [][]byte
		for i := 0; i < len(b); i += n {
			end := i + n
			if end > len(b) {
				end = len(b)
			}
			out = append(out, b[i:end])
		}
		if len(out) == 0 {
			out = append(out, b[:0])
		}
		return out
	}
}

func randChunker(seed uint64) func([]byte) [][]byte {
	return func(b []byte) [][]byte {
		r := rand.New(rand.NewPCG(seed, seed*2+1))
		var out [][]byte
		i := 0
		for i < len(b) {
			step := 1 + r.IntN(13)
			end := i + step
			if end > len(b) {
				end = len(b)
			}
			out = append(out, b[i:end])
			i = end
		}
		if len(out) == 0 {
			out = append(out, b[:0])
		}
		return out
	}
}

func eventsEqual(a, b []event) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].kind != b[i].kind || a[i].typ != b[i].typ || a[i].op != b[i].op || !bytes.Equal(a[i].data, b[i].data) {
			return false
		}
	}
	return true
}

func outcomesEqual(a, b outcome) bool {
	return a.protoErr == b.protoErr && a.closeCode == b.closeCode &&
		errors.Is(a.otherErr, b.otherErr) && eventsEqual(a.events, b.events)
}

// runCase drives the stream through every chunker and asserts the outcome is the
// same as the whole-stream outcome AND matches want.
func runCase(t *testing.T, cfg Config, stream []byte, want outcome) {
	t.Helper()
	base := drive(cfg, stream, chunkers["whole"])
	if !outcomesEqual(base, want) {
		t.Fatalf("whole outcome = %v, want %v", base, want)
	}
	for name, ch := range chunkers {
		got := drive(cfg, stream, ch)
		if !outcomesEqual(got, base) {
			t.Errorf("chunker %q outcome = %v, want %v", name, got, base)
		}
	}
}

func msgEv(typ MessageType, data []byte) event { return event{kind: "msg", typ: typ, data: data} }
func ctlEv(op Opcode, data []byte) event       { return event{kind: "ctl", op: op, data: data} }

var srv = Config{IsServer: true, ReadLimit: 16 << 20}

// --- happy-path cases --------------------------------------------------------

func TestTextEcho(t *testing.T) {
	p := []byte("Hello, world!")
	stream := cat(mc(true, opText, p).encode(), mc(true, opClose, closePayload(1000, nil)).encode())
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Text, p)},
		closeCode: 1000,
	})
}

func TestBinaryEcho(t *testing.T) {
	p := mustHex("00fffefdfcfb00ff")
	stream := cat(mc(true, opBinary, p).encode(), mc(true, opClose, closePayload(1000, nil)).encode())
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Binary, p)},
		closeCode: 1000,
	})
}

func TestEmptyMessages(t *testing.T) {
	stream := cat(
		mc(true, opText, nil).encode(),
		mc(true, opBinary, nil).encode(),
		mc(true, opClose, nil).encode(),
	)
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Text, []byte{}), msgEv(Binary, []byte{})},
		closeCode: 1005, // empty close payload = no status
	})
}

func TestFragmentedText(t *testing.T) {
	stream := cat(
		mc(false, opText, []byte("frag1")).encode(),
		mc(false, opCont, []byte("frag2")).encode(),
		mc(true, opCont, []byte("frag3")).encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Text, []byte("frag1frag2frag3"))},
		closeCode: 1000,
	})
}

func TestInterleavedPing(t *testing.T) {
	stream := cat(
		mc(false, opText, []byte("frag1")).encode(),
		mc(true, opPing, []byte("PING")).encode(),
		mc(true, opCont, []byte("frag2")).encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srv, stream, outcome{
		events: []event{
			ctlEv(Ping, []byte("PING")),
			msgEv(Text, []byte("frag1frag2")),
		},
		closeCode: 1000,
	})
}

func TestPongIgnored(t *testing.T) {
	stream := cat(
		mc(true, opPong, []byte("unsolicited")).encode(),
		mc(true, opText, []byte("hi")).encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srv, stream, outcome{
		events: []event{
			ctlEv(Pong, []byte("unsolicited")),
			msgEv(Text, []byte("hi")),
		},
		closeCode: 1000,
	})
}

func TestCloseWithCodeAndReason(t *testing.T) {
	stream := mc(true, opClose, closePayload(1001, []byte("bye"))).encode()
	got := drive(srv, stream, chunkers["whole"])
	if got.closeCode != 1001 {
		t.Fatalf("closeCode = %d, want 1001", got.closeCode)
	}
	// reason is carried on the CloseError; verify via a direct parse.
	p := NewParser(srv)
	_, err := p.Parse(append([]byte(nil), stream...), &recSink{})
	var ce *CloseError
	if !errors.As(err, &ce) || ce.Code != 1001 || ce.Reason != "bye" {
		t.Fatalf("CloseError = %+v, want code 1001 reason bye", err)
	}
	if !bytes.Equal(ce.EchoPayload(), []byte{0x03, 0xe9}) {
		t.Fatalf("EchoPayload = %x, want 03e9", ce.EchoPayload())
	}
}

func TestNoStatusCloseEchoEmpty(t *testing.T) {
	ce := &CloseError{Code: StatusNoStatusReceived}
	if ce.EchoPayload() != nil {
		t.Fatalf("EchoPayload for 1005 = %x, want nil", ce.EchoPayload())
	}
}

// --- protocol violations -> the correct Status -------------------------------

func TestProtocolViolations(t *testing.T) {
	hello := []byte("Hello, world!")
	cases := []struct {
		name   string
		stream []byte
		status Status
	}{
		{"rsv1-no-ext", wireFrame{fin: true, opcode: opText, payload: hello, masked: true, rsv1: true}.encode(), 1002},
		{"rsv2", wireFrame{fin: true, opcode: opText, payload: hello, masked: true, rsv2: true}.encode(), 1002},
		{"rsv3", wireFrame{fin: true, opcode: opText, payload: hello, masked: true, rsv3: true}.encode(), 1002},
		{"reserved-opcode-3", mc(true, 0x3, nil).encode(), 1002},
		{"reserved-opcode-B", mc(true, 0xB, nil).encode(), 1002},
		{"fragmented-control", mc(false, opPing, []byte("x")).encode(), 1002},
		{"oversized-control", mc(true, opPing, bytes.Repeat([]byte{0xFE}, 126)).encode(), 1002},
		{"orphan-continuation", mc(true, opCont, hello).encode(), 1002},
		{"interleaved-data", cat(mc(false, opText, []byte("a")).encode(), mc(true, opText, []byte("b")).encode()), 1002},
		{"unmasked-client", wireFrame{fin: true, opcode: opText, payload: hello, masked: false}.encode(), 1002},
		{"nonminimal-len16", wireFrame{fin: true, opcode: opText, payload: hello, masked: true, lenForm: 16}.encode(), 1002},
		{"nonminimal-len64", wireFrame{fin: true, opcode: opText, payload: hello, masked: true, lenForm: 64}.encode(), 1002},
		{"close-len1", wireFrame{fin: true, opcode: opClose, payload: []byte{0x03}, masked: true}.encode(), 1002},
		{"close-invalid-code", mc(true, opClose, closePayload(999, nil)).encode(), 1002},
		{"close-reason-bad-utf8", mc(true, opClose, cat([]byte{0x03, 0xe8}, mustHex("eda080"))).encode(), 1002},
		{"text-invalid-utf8", mc(true, opText, mustHex("cebae1bdb9cf83cebcceb5eda080656469746564")).encode(), 1007},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runCase(t, srv, tc.stream, outcome{protoErr: tc.status})
		})
	}
}

// TestUTF8FailFastFragmented verifies an invalid code point split across
// continuation fragments fails with 1007 regardless of chunking (the fail-fast
// property, Autobahn §6.4).
func TestUTF8FailFastFragmented(t *testing.T) {
	stream := cat(
		mc(false, opText, mustHex("cebae1bdb9cf83cebcceb5")).encode(),
		mc(false, opCont, mustHex("f4908080")).encode(), // U+10FFFF+1, invalid
		mc(true, opCont, mustHex("656469746564")).encode(),
	)
	runCase(t, srv, stream, outcome{protoErr: 1007})
}

func TestValidUTF8Boundary(t *testing.T) {
	// κόσμε split mid-code-point across fragments stays valid.
	full := mustHex("cebae1bdb9cf83cebcceb5")
	stream := cat(
		mc(false, opText, full[:3]).encode(),
		mc(false, opCont, full[3:7]).encode(),
		mc(true, opCont, full[7:]).encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Text, full)},
		closeCode: 1000,
	})
}

// --- close validation precedence ---------------------------------------------

func TestCloseValidCodes(t *testing.T) {
	for _, code := range []int{1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 3000, 3999, 4000, 4999} {
		stream := mc(true, opClose, closePayload(code, nil)).encode()
		runCase(t, srv, stream, outcome{closeCode: Status(code)})
	}
}

func TestCloseInvalidCodes(t *testing.T) {
	for _, code := range []int{0, 999, 1004, 1005, 1006, 1016, 1100, 2000, 2999} {
		stream := mc(true, opClose, closePayload(code, nil)).encode()
		runCase(t, srv, stream, outcome{protoErr: 1002})
	}
}

// --- compression (RSV1) ------------------------------------------------------

var srvZip = Config{IsServer: true, Deflate: true, ReadLimit: 16 << 20}

func TestCompressedTextMessage(t *testing.T) {
	body := []byte("the quick brown fox jumps over the lazy dog, the quick brown fox")
	comp := deflateBody(body)
	stream := cat(
		wireFrame{fin: true, opcode: opText, payload: comp, masked: true, rsv1: true}.encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srvZip, stream, outcome{
		events:    []event{msgEv(Text, body)},
		closeCode: 1000,
	})
}

func TestCompressedBinaryFragmented(t *testing.T) {
	body := bytes.Repeat([]byte("ABCD1234"), 100)
	comp := deflateBody(body)
	half := len(comp) / 2
	stream := cat(
		wireFrame{fin: false, opcode: opBinary, payload: comp[:half], masked: true, rsv1: true}.encode(),
		mc(true, opCont, comp[half:]).encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srvZip, stream, outcome{
		events:    []event{msgEv(Binary, body)},
		closeCode: 1000,
	})
}

// incompressibleBytes returns n high-entropy bytes (a deterministic LCG) that
// deflate barely shrinks, so the compressed body is ~n — used to size the
// compressed accumulation buffer above/below the retention bound.
func incompressibleBytes(n int) []byte {
	b := make([]byte, n)
	x := uint32(0x12345678)
	for i := range b {
		x = x*1664525 + 1013904223
		b[i] = byte(x >> 24)
	}
	return b
}

// TestCompressedBufferRetentionBounded pins the M3 idle-memory bound for the
// permessage-deflate accumulation buffer (compBuf): an incompressible message
// whose compressed body lands in (peakBufThreshold, compressedPeakBufThreshold]
// is RETAINED across messages (the realloc-free throughput fix), but one whose
// compressed body exceeds the bound is RELEASED so an idle connection that once
// received a large compressed message cannot pin peak memory.
func TestCompressedBufferRetentionBounded(t *testing.T) {
	// (a) compressed body in (64 KiB, 128 KiB] => retained (not released to nil).
	compMid := deflateBody(incompressibleBytes(100 << 10))
	if len(compMid) <= peakBufThreshold || len(compMid) > compressedPeakBufThreshold {
		t.Fatalf("setup: compressed body %d not in (%d, %d]", len(compMid), peakBufThreshold, compressedPeakBufThreshold)
	}
	p := NewParser(srvZip)
	if _, err := p.Parse(wireFrame{fin: true, opcode: opBinary, payload: compMid, masked: true, rsv1: true}.encode(), &recSink{}); err != nil {
		t.Fatalf("parse mid: %v", err)
	}
	if got := cap(p.compBuf); got <= peakBufThreshold || got > compressedPeakBufThreshold {
		t.Fatalf("compBuf cap=%d after mid-size compressed body, want RETAINED in (%d, %d]", got, peakBufThreshold, compressedPeakBufThreshold)
	}

	// (b) compressed body > 128 KiB => released (cap winds back under the bound).
	compBig := deflateBody(incompressibleBytes(200 << 10))
	if len(compBig) <= compressedPeakBufThreshold {
		t.Fatalf("setup: compressed body %d not > %d", len(compBig), compressedPeakBufThreshold)
	}
	p2 := NewParser(srvZip)
	if _, err := p2.Parse(wireFrame{fin: true, opcode: opBinary, payload: compBig, masked: true, rsv1: true}.encode(), &recSink{}); err != nil {
		t.Fatalf("parse big: %v", err)
	}
	if got := cap(p2.compBuf); got > compressedPeakBufThreshold {
		t.Fatalf("compBuf cap=%d after oversized compressed body, want RELEASED (<= %d)", got, compressedPeakBufThreshold)
	}
}

func TestCompressedInvalidUTF8(t *testing.T) {
	// Compressed text whose DECOMPRESSED bytes are invalid UTF-8 -> 1007.
	bad := mustHex("cebae1bdb9cf83cebcceb5eda080656469746564")
	comp := deflateBody(bad)
	stream := wireFrame{fin: true, opcode: opText, payload: comp, masked: true, rsv1: true}.encode()
	runCase(t, srvZip, stream, outcome{protoErr: 1007})
}

func TestCompressedCorruptStream(t *testing.T) {
	stream := wireFrame{fin: true, opcode: opBinary, payload: []byte{0xff, 0xff, 0xff, 0xff, 0xff}, masked: true, rsv1: true}.encode()
	runCase(t, srvZip, stream, outcome{protoErr: 1002})
}

func TestRSV1OnContinuation(t *testing.T) {
	// RSV1 is legal only on the first data frame; on a continuation -> 1002.
	stream := cat(
		wireFrame{fin: false, opcode: opText, payload: deflateBody([]byte("hi")), masked: true, rsv1: true}.encode(),
		wireFrame{fin: true, opcode: opCont, payload: []byte("x"), masked: true, rsv1: true}.encode(),
	)
	runCase(t, srvZip, stream, outcome{protoErr: 1002})
}

func TestRSV1WithoutNegotiation(t *testing.T) {
	// Compression NOT negotiated: RSV1 on a data frame -> 1002.
	stream := wireFrame{fin: true, opcode: opText, payload: []byte("hi"), masked: true, rsv1: true}.encode()
	runCase(t, srv, stream, outcome{protoErr: 1002})
}

// --- read limit --------------------------------------------------------------

func TestReadLimit(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 100}
	stream := mc(true, opBinary, bytes.Repeat([]byte{0x41}, 200)).encode()
	runCase(t, cfg, stream, outcome{protoErr: 1009})
}

func TestReadLimitFragmentedSum(t *testing.T) {
	// Two 60-byte fragments exceed a 100-byte limit on the second frame.
	cfg := Config{IsServer: true, ReadLimit: 100}
	stream := cat(
		mc(false, opBinary, bytes.Repeat([]byte{0x41}, 60)).encode(),
		mc(true, opCont, bytes.Repeat([]byte{0x42}, 60)).encode(),
	)
	runCase(t, cfg, stream, outcome{protoErr: 1009})
}

// --- aliasing contract -------------------------------------------------------

// TestSingleFrameAliasesInput verifies that an uncompressed single-frame message
// is delivered by aliasing the (unmasked-in-place) input slice, while a
// multi-frame message is delivered from a copy.
func TestSingleFrameAliasesInput(t *testing.T) {
	body := []byte("alias me")
	stream := mc(true, opBinary, body).encode()
	in := append([]byte(nil), stream...)
	p := NewParser(srv)
	var gotPtr *byte
	sink := sinkFunc{msg: func(typ MessageType, data []byte) error {
		if len(data) > 0 {
			gotPtr = &data[0]
		}
		return nil
	}}
	if _, err := p.Parse(in, sink); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	// The delivered payload must point INTO the input buffer (zero copy).
	payloadStart := &in[len(in)-len(body)]
	if gotPtr != payloadStart {
		t.Fatalf("single-frame message did not alias input (got %p want %p)", gotPtr, payloadStart)
	}
}

// TestMultiFrameUsesReassembly verifies a fragmented message is NOT aliased to
// the input (it is reassembled into the parser buffer).
func TestMultiFrameUsesReassembly(t *testing.T) {
	stream := cat(
		mc(false, opBinary, []byte("aa")).encode(),
		mc(true, opCont, []byte("bb")).encode(),
	)
	in := append([]byte(nil), stream...)
	p := NewParser(srv)
	var aliased bool
	sink := sinkFunc{msg: func(typ MessageType, data []byte) error {
		for i := range in {
			if len(data) > 0 && &in[i] == &data[0] {
				aliased = true
			}
		}
		return nil
	}}
	if _, err := p.Parse(in, sink); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if aliased {
		t.Fatalf("multi-frame message aliased the input; expected a reassembly copy")
	}
}

type sinkFunc struct {
	msg func(MessageType, []byte) error
	ctl func(Opcode, []byte) error
}

func (s sinkFunc) Message(t MessageType, d []byte) error {
	if s.msg != nil {
		return s.msg(t, d)
	}
	return nil
}
func (s sinkFunc) Control(o Opcode, d []byte) error {
	if s.ctl != nil {
		return s.ctl(o, d)
	}
	return nil
}

// --- sink error propagation --------------------------------------------------

func TestSinkErrorPropagates(t *testing.T) {
	stream := mc(true, opText, []byte("hi")).encode()
	p := NewParser(srv)
	sink := &recSink{failOn: 1}
	_, err := p.Parse(append([]byte(nil), stream...), sink)
	if !errors.Is(err, errSinkBoom) {
		t.Fatalf("err = %v, want errSinkBoom", err)
	}
}

// --- multi-message stream over one parser ------------------------------------

func TestMultipleMessagesOneStream(t *testing.T) {
	stream := cat(
		mc(true, opText, []byte("one")).encode(),
		mc(true, opPing, []byte("p")).encode(),
		mc(true, opBinary, []byte("two")).encode(),
		mc(false, opText, []byte("a")).encode(),
		mc(true, opCont, []byte("b")).encode(),
		mc(true, opClose, closePayload(1000, nil)).encode(),
	)
	runCase(t, srv, stream, outcome{
		events: []event{
			msgEv(Text, []byte("one")),
			ctlEv(Ping, []byte("p")),
			msgEv(Binary, []byte("two")),
			msgEv(Text, []byte("ab")),
		},
		closeCode: 1000,
	})
}

// --- large single frame split across many calls ------------------------------

func TestLargeFramePartialPayload(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 4096) // 64 KiB
	stream := cat(mc(true, opBinary, body).encode(), mc(true, opClose, closePayload(1000, nil)).encode())
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Binary, body)},
		closeCode: 1000,
	})
}

// closePayload builds a close-frame payload (2-byte code + reason); a negative
// code yields an empty payload.
func closePayload(code int, reason []byte) []byte {
	if code < 0 {
		return nil
	}
	p := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(p, uint16(code))
	copy(p[2:], reason)
	return p
}

// --- mid-pool inflated deferral / reuse (Slice 2) ----------------------------
//
// These tests pin the R4 ordering hazard: `inflated` is delivered to sink.Message
// AFTER endMessage, so the pooled buffer it aliases must be DETACHED before
// delivery and returned (pool.PutMid) only AFTER the callback returns — never
// recycled mid-delivery (a use-after-return into the shared free-list) and never
// double-Put. The cap-identity invariant (A5) decides whether the delivered `out`
// is still the pooled buffer (no Decompress grow) or a fresh-make (hint too small,
// grown path). Both paths are covered.

// randPayload returns n deterministic pseudo-random (incompressible) bytes, so the
// deflate body is a STORED block slightly larger than n and the decompressed output
// lands exactly on its 128 KiB / 256 KiB size class.
func randPayload(n int) []byte {
	r := rand.NewChaCha8([32]byte{1, 2, 3, 4, 5, 6, 7, 8})
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint64())
	}
	return b
}

// compressedFrame builds a single masked RSV1 permessage-deflate binary frame
// carrying the deflated body of payload (what a client sends to the server parser).
func compressedFrame(payload []byte) []byte {
	return wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: deflateBody(payload), masked: true}.encode()
}

// deferralSink retains and snapshots the delivered out, asserts its bytes, and —
// when probeLen>0 — probes the mid pool DURING delivery to prove the in-flight
// pooled buffer has been detached (a GetMid here must never hand back the buffer
// currently being delivered).
type deferralSink struct {
	t        *testing.T
	want     []byte
	backing  *byte  // &out[0] recorded during Message
	snapshot []byte // copy of out taken during Message
	probeLen int    // if >0, GetMid(probeLen) inside Message and assert != backing
}

func (s *deferralSink) Message(_ MessageType, out []byte) error {
	s.backing = &out[0]
	s.snapshot = append([]byte(nil), out...)
	if !bytes.Equal(out, s.want) {
		s.t.Errorf("delivered out mismatch: len=%d want=%d", len(out), len(s.want))
	}
	if s.probeLen > 0 {
		p := pool.GetMid(s.probeLen)
		if &(*p)[0] == s.backing {
			s.t.Errorf("inflated buffer recycled BEFORE delivery (use-after-return into the shared free-list)")
		}
		pool.PutMid(p)
	}
	return nil
}
func (s *deferralSink) Control(Opcode, []byte) error { return nil }

// TestDeflateInflatedDeferredRecycle covers the NO-GROW path: the pooled inflated
// buffer fills its class exactly (cap(out)==cap(*ref)), so `out` IS the pooled
// buffer. It must survive delivery and be returned to the pool exactly once after.
func TestDeflateInflatedDeferredRecycle(t *testing.T) {
	const size = 128 << 10 // == MinMid; the 128 KiB body lands exactly on its class
	payload := randPayload(size)
	frame := compressedFrame(payload)
	p := NewParser(Config{IsServer: true, Deflate: true})

	// Warm up: two deliveries prime inflatedHint and leave a warm 128 KiB buffer in
	// the pool so the measured delivery takes the pooled (no-grow) path.
	warm := &deferralSink{t: t, want: payload}
	for i := 0; i < 2; i++ {
		if _, err := p.Parse(append([]byte(nil), frame...), warm); err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
	}

	meas := &deferralSink{t: t, want: payload, probeLen: size}
	if _, err := p.Parse(append([]byte(nil), frame...), meas); err != nil {
		t.Fatalf("measured parse: %v", err)
	}
	if !bytes.Equal(meas.snapshot, payload) {
		t.Errorf("snapshot taken during delivery does not match payload (bytes corrupted)")
	}
	// The buffer popped at Decompress and Put back after delivery is the LIFO top:
	// recovering the SAME backing proves real pooling (Put happened, no leak).
	got := pool.GetMid(size)
	if &(*got)[0] != meas.backing {
		t.Errorf("delivered inflated buffer was not returned to the pool (no reuse / leaked)")
	}
	// No double-Put: the same backing must not appear a second time in the bucket.
	got2 := pool.GetMid(size)
	if &(*got2)[0] == meas.backing {
		t.Errorf("inflated buffer double-Put: same backing handed out twice")
	}
	pool.PutMid(got)
	pool.PutMid(got2)
}

// TestDeflateInflatedGrownPath covers the GROWN path: inflatedHint is primed one
// class too small, so GetMid returns an undersized buffer, Decompress reallocates,
// and `out` is a fresh-make distinct from the abandoned pooled ref. The abandoned
// ref must be Put exactly once (before delivery, safe — its bytes were copied into
// out) and the fresh `out` must NEVER be pooled (endMessage drops it).
func TestDeflateInflatedGrownPath(t *testing.T) {
	const (
		smallSize = 128 << 10 // primes inflatedHint to the 128 KiB class
		bigSize   = 256 << 10 // decompresses to 256 KiB -> forces a Decompress grow
	)
	small := randPayload(smallSize)
	big := randPayload(bigSize)
	p := NewParser(Config{IsServer: true, Deflate: true})

	// Deliver the small message first so inflatedHint == 131072 (128 KiB class).
	if _, err := p.Parse(compressedFrame(small), &deferralSink{t: t, want: small}); err != nil {
		t.Fatalf("prime parse: %v", err)
	}

	// Deliver the big message: GetMid(131072) hands back a 128 KiB buffer, Decompress
	// grows past it, out becomes a fresh 256 KiB make; the 128 KiB ref is abandoned.
	meas := &deferralSink{t: t, want: big}
	if _, err := p.Parse(compressedFrame(big), meas); err != nil {
		t.Fatalf("grown parse: %v", err)
	}
	if !bytes.Equal(meas.snapshot, big) {
		t.Errorf("grown-path delivered bytes do not match the 256 KiB payload")
	}
	// The fresh grown `out` must not have been pooled: a GetMid of its class must not
	// return its backing (would indicate an erroneous PutMid of the grown buffer).
	g1 := pool.GetMid(bigSize)
	g2 := pool.GetMid(bigSize)
	if &(*g1)[0] == meas.backing || &(*g2)[0] == meas.backing {
		t.Errorf("grown (fresh-make) inflated buffer was erroneously pooled")
	}
	pool.PutMid(g1)
	pool.PutMid(g2)
}

// deflateHeader crafts a masked single-frame data-frame header (FIN set) declaring
// a compressed (rsv1) body of the given length, WITHOUT a body — so a test can
// feed a header that declares more than the server will accept and observe the
// reject-before-allocate path without materializing the declared bytes.
func deflateHeader(rsv1 bool, length uint64) []byte {
	b0 := byte(0x80 | opBinary) // FIN + binary opcode
	if rsv1 {
		b0 |= 0x40 // RSV1 (permessage-deflate)
	}
	out := []byte{b0, 0x80 | 127} // masked, 8-byte extended length
	var ext [8]byte
	binary.BigEndian.PutUint64(ext[:], length)
	out = append(out, ext[:]...)
	out = append(out, 0x37, 0xfa, 0x21, 0x3d) // mask key
	return out
}

// TestDeflateCompBufRespectsReadLimit locks in the F1 ReadLimit gate on the
// compressed-presize GetMid in beginFrame: a header declaring a length the server
// would REJECT (h.Length > ReadLimit) must not check out a pooled mid buffer
// (reject-before-allocate restored, no compRef leak), while a header within the
// limit pools normally. ReadLimit sits in [MinMid, MaxMid) so both the gate term
// and the pooling term are live.
func TestDeflateCompBufRespectsReadLimit(t *testing.T) {
	const readLimit = 256 << 10 // 256 KiB, in [MinMid=128 KiB, MaxMid=2 MiB)
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: readLimit}

	// (a) Reject case: declare h.Length in (ReadLimit, MaxMid] = 1 MiB. Prime the
	// pool's 1 MiB class so that, IF the gate were broken and GetMid(1 MiB) ran, the
	// retained counter would drop by exactly one class — a precise "GetMid was not
	// called" probe that does not depend on the pool being empty.
	const declared = 1 << 20 // 1 MiB, > readLimit but <= MaxMid
	prime := pool.GetMid(declared)
	pool.PutMid(prime) // now one 1 MiB buffer is cached; retained == 1 MiB for that class
	before := pool.MidRetainedBytes()

	p := NewParser(cfg)
	_, err := p.Parse(deflateHeader(true, declared), &recSink{})
	var pe *ProtocolError
	if !errors.As(err, &pe) || pe.Status != StatusMessageTooBig {
		t.Fatalf("reject case: got err=%v, want *ProtocolError status 1009", err)
	}
	if p.compRef != nil {
		t.Errorf("reject case: compRef checked out for a length the server rejected (leak / no reject-before-allocate)")
	}
	if after := pool.MidRetainedBytes(); after != before {
		t.Errorf("reject case: midRetained changed %d -> %d — GetMid was called for a rejected length", before, after)
	}

	// (b) Positive case: h.Length <= ReadLimit must pool normally. Use an
	// incompressible ~200 KiB body (compressed length stays under 256 KiB, above
	// MinMid). Feed header + all-but-last body byte so the message stalls with the
	// pooled compBuf still checked out and observable.
	body := deflateBody(incompressibleBytes(200 << 10))
	if len(body) < pool.MinMid || len(body) > readLimit {
		t.Fatalf("setup: compressed body %d not in [MinMid=%d, ReadLimit=%d]", len(body), pool.MinMid, readLimit)
	}
	frame := wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: body, masked: true}.encode()
	p2 := NewParser(cfg)
	if _, err := p2.Parse(append([]byte(nil), frame[:len(frame)-1]...), &recSink{}); err != nil {
		t.Fatalf("positive case: partial parse returned %v, want nil (incomplete)", err)
	}
	if p2.compRef == nil {
		t.Errorf("positive case: a within-limit compressed body did not pool compBuf")
	}
	if got := cap(p2.compBuf); got > readLimit || got > pool.MaxMid {
		t.Errorf("positive case: pooled compBuf cap=%d exceeds min(ReadLimit=%d, MaxMid=%d)", got, readLimit, pool.MaxMid)
	}
}

// TestDeflateStalledMidBodyBoundedPin exercises the F1 in-flight pinning path the
// old idle probe never reached: N connections each receive a >=128 KiB compressed
// header plus only a PARTIAL body, so the message never completes and each holds
// its pooled compBuf in flight. The pin per connection must be bounded by
// min(ReadLimit, MaxMid), and the aggregate by min(ReadLimit, MaxMid)*N — i.e. the
// declared, operator-controllable maximum, never more.
func TestDeflateStalledMidBodyBoundedPin(t *testing.T) {
	const (
		readLimit = 256 << 10 // 256 KiB; min(ReadLimit, MaxMid) == 256 KiB
		N         = 100
	)
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: readLimit}
	bound := readLimit
	if pool.MaxMid < bound {
		bound = pool.MaxMid
	}
	body := deflateBody(incompressibleBytes(200 << 10)) // ~200 KiB compressed, class 256 KiB
	if len(body) < pool.MinMid || len(body) > readLimit {
		t.Fatalf("setup: compressed body %d not in [MinMid=%d, ReadLimit=%d]", len(body), pool.MinMid, readLimit)
	}
	frame := wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: body, masked: true}.encode()
	partial := frame[:len(frame)-1] // header + all-but-last body byte: never completes

	parsers := make([]*Parser, N)
	var total int
	for i := range parsers {
		p := NewParser(cfg)
		if _, err := p.Parse(append([]byte(nil), partial...), &recSink{}); err != nil {
			t.Fatalf("conn %d: partial parse returned %v, want nil (stalled)", i, err)
		}
		if p.compRef == nil {
			t.Fatalf("conn %d: stalled body did not check out a pooled compBuf", i)
		}
		pin := cap(p.compBuf)
		if pin > bound {
			t.Fatalf("conn %d: in-flight pin %d exceeds min(ReadLimit, MaxMid)=%d", i, pin, bound)
		}
		total += pin
		parsers[i] = p
	}
	if total > bound*N {
		t.Errorf("aggregate in-flight pin %d exceeds min(ReadLimit, MaxMid)*N = %d", total, bound*N)
	}
	runtime.KeepAlive(parsers)
}

// --- Phase 3: fragmented-compressed compBuf pre-size (compHint) --------------
//
// Real clients fragment a compressed message into many small frames (gorilla's
// ~4 KB write buffer turns a 128 KiB body into ~33 frames), so every message's
// FIRST frame carries FIN=0 and the OLD pre-size gate (h.FIN) never fired —
// compBuf rode the per-message append ramp (512B→~128 KiB, ~10 reallocs). Phase
// 3 sources the pre-size from a per-conn compHint (the prior same-size message's
// realized compressed length) so a fragmented message pre-sizes compBuf in ONE
// pooled GetMid. These tests pin: (1) the ramp is gone (alloc parity with the
// single-frame path), (2) the stale-SMALL hint grow path stays correct and
// leak-free, (3) the won <=64 KiB band stays OFF the pool.

// discardSink delivers nothing downstream and allocates nothing, so an
// AllocsPerRun closure measures only the parser/codec/pool cost (recSink would
// add a per-message copy that masks the buffer-pool floor).
type discardSink struct{}

func (discardSink) Message(MessageType, []byte) error { return nil }
func (discardSink) Control(Opcode, []byte) error      { return nil }

// fragmentedCompressed splits an already-deflated body into nFrags masked frames
// — the first FIN=0 RSV1 binary frame, the rest FIN=0 continuations, the last
// FIN=1 — mirroring a client whose write buffer fragments one compressed message.
// permessage-deflate reconstructs the stream by concatenating frame payloads, so
// splitting at arbitrary byte boundaries is valid and is exactly what the parser
// reassembles into compBuf.
func fragmentedCompressed(comp []byte, nFrags int) []byte {
	if nFrags < 1 {
		nFrags = 1
	}
	chunk := (len(comp) + nFrags - 1) / nFrags
	if chunk < 1 {
		chunk = 1
	}
	var out []byte
	first := true
	for i := 0; i < len(comp); i += chunk {
		end := i + chunk
		if end > len(comp) {
			end = len(comp)
		}
		f := wireFrame{fin: end >= len(comp), masked: true, payload: comp[i:end]}
		if first {
			f.opcode = opBinary
			f.rsv1 = true
			first = false
		} else {
			f.opcode = opCont
		}
		out = append(out, f.encode()...)
	}
	return out
}

// TestDeflateFragmentedCompBufAllocs is the TEST-FIDELITY fix: the single-FIN-frame
// alloc tests could not see the compBuf append ramp because the FIN-gated pre-size
// hid it. Here a 128 KiB body is fed as ~33 FIN=0 frames + a FIN=1 frame (a
// fragmenting client). Phase 3 must make the fragmented path pay the SAME pooled
// floor as the single-frame path; pre-Phase-3 it paid that floor PLUS ~10 compBuf
// reallocs. The assertion is RELATIVE (parity with the single-frame baseline) so it
// does not hinge on the codec's absolute alloc floor — only on the ramp being gone.
func TestDeflateFragmentedCompBufAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race; the alloc gate runs without -race")
	}
	const size = 128 << 10
	payload := randPayload(size)
	comp := deflateBody(payload)
	single := wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: comp, masked: true}.encode()
	frag := fragmentedCompressed(comp, 33) // ~4 KB/frame, like gorilla's write buffer
	sink := discardSink{}

	// The compressed path copies each frame's payload into compBuf BEFORE unmasking,
	// so the input stream is never mutated and can be reused across iterations without
	// a per-iteration copy that would pollute the alloc count.
	measure := func(stream []byte) float64 {
		p := NewParser(Config{IsServer: true, Deflate: true})
		for i := 0; i < 3; i++ { // prime compHint + inflatedHint and leave warm pooled buffers
			if _, err := p.Parse(stream, sink); err != nil {
				t.Fatalf("warmup: %v", err)
			}
		}
		return testing.AllocsPerRun(200, func() {
			if _, err := p.Parse(stream, sink); err != nil {
				t.Fatal(err)
			}
		})
	}
	singleAllocs := measure(single)
	fragAllocs := measure(frag)
	t.Logf("128 KiB compressed: single-frame %.2f allocs/op, fragmented(33 frames) %.2f allocs/op", singleAllocs, fragAllocs)
	if fragAllocs > singleAllocs+1 {
		t.Fatalf("fragmented %.2f allocs/op vs single-frame %.2f: compBuf append ramp not eliminated (expected parity)", fragAllocs, singleAllocs)
	}
}

// TestDeflateFragmentedStaleSmallCompHint exercises the documented stale-SMALL
// hazard: when the prior message was SMALLER than the current one, the fragmented
// first frame pre-sizes compBuf from a too-small compHint, so append grows compBuf
// past the pooled buffer's cap to a NEW backing while compRef still points at the
// original. The unconditional PutMid(compRef) must return the ORIGINAL (now
// unreferenced) buffer and the grown backing must drop to GC — the message must
// still decompress correctly and the pool must not be corrupted.
func TestDeflateFragmentedStaleSmallCompHint(t *testing.T) {
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: 16 << 20}
	smallPayload := randPayload(130 << 10) // ~130 KiB compressed -> pools (>= MinMid), compHint small
	bigPayload := randPayload(600 << 10)   // ~600 KiB compressed -> exceeds the stale-small pooled cap
	smallComp := deflateBody(smallPayload)
	bigComp := deflateBody(bigPayload)
	if len(smallComp) < pool.MinMid {
		t.Fatalf("setup: small compressed body %d < MinMid %d (would not pool, no stale hint)", len(smallComp), pool.MinMid)
	}
	if len(bigComp) <= len(smallComp) {
		t.Fatalf("setup: big compressed body %d not > small %d (no grow forced)", len(bigComp), len(smallComp))
	}
	p := NewParser(cfg)

	// 1) Small fragmented message primes compHint to the SMALL realized length.
	s1 := &recSink{}
	if _, err := p.Parse(fragmentedCompressed(smallComp, 16), s1); err != nil {
		t.Fatalf("small parse: %v", err)
	}
	if len(s1.events) != 1 || !bytes.Equal(s1.events[0].data, smallPayload) {
		t.Fatalf("small message mis-delivered")
	}
	if p.compHint != len(smallComp) {
		t.Fatalf("compHint = %d after small message, want %d", p.compHint, len(smallComp))
	}

	// 2) Big fragmented message: its first (FIN=0) frame pre-sizes compBuf from the
	// stale-SMALL compHint, so append grows it past the pooled cap to a new backing.
	s2 := &recSink{}
	if _, err := p.Parse(fragmentedCompressed(bigComp, 64), s2); err != nil {
		t.Fatalf("big parse (stale-small hint): %v", err)
	}
	if len(s2.events) != 1 || !bytes.Equal(s2.events[0].data, bigPayload) {
		t.Fatalf("big message mis-delivered after stale-small pre-size (grown compBuf corrupted)")
	}
	if p.compHint != len(bigComp) {
		t.Fatalf("compHint = %d after big message, want self-correct to %d", p.compHint, len(bigComp))
	}

	// 3) Pool integrity: the ORIGINAL pooled buffer (not the grown backing) was
	// returned, and compHint self-corrected, so a repeat big message (now warm-sized)
	// still delivers correctly.
	s3 := &recSink{}
	if _, err := p.Parse(fragmentedCompressed(bigComp, 64), s3); err != nil {
		t.Fatalf("repeat big parse: %v", err)
	}
	if len(s3.events) != 1 || !bytes.Equal(s3.events[0].data, bigPayload) {
		t.Fatalf("repeat big message mis-delivered (pool corrupted by a grown-backing Put)")
	}
}

// TestDeflateFragmentedWonBandStaysOffPool proves the won <=64 KiB band is
// unchanged: a 64 KiB incompressible body's compressed length is < MinMid, so in
// steady state compHint stays < MinMid and the fragmented first frame's pre-size
// gate (size >= MinMid) is false — compBuf never leaves the zero-pool per-conn
// append path (compRef stays nil even while a message is in flight).
func TestDeflateFragmentedWonBandStaysOffPool(t *testing.T) {
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: 16 << 20}
	payload := randPayload(64 << 10) // 64 KiB incompressible -> compressed ~64 KiB < MinMid
	comp := deflateBody(payload)
	if len(comp) >= pool.MinMid {
		t.Fatalf("setup: 64 KiB compressed body %d >= MinMid %d (would pool)", len(comp), pool.MinMid)
	}
	stream := fragmentedCompressed(comp, 16)
	p := NewParser(cfg)
	for i := 0; i < 3; i++ { // converge compHint to the won-band realized length
		s := &recSink{}
		if _, err := p.Parse(append([]byte(nil), stream...), s); err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
		if len(s.events) != 1 || !bytes.Equal(s.events[0].data, payload) {
			t.Fatalf("warmup %d mis-delivered", i)
		}
	}
	if p.compHint >= pool.MinMid {
		t.Fatalf("won-band compHint %d >= MinMid %d: steady state would force the pool", p.compHint, pool.MinMid)
	}
	// STALL mid-message (drop the last payload byte) so the in-flight compBuf is
	// observable: with compHint < MinMid the gate is false, so compRef must be nil.
	partial := stream[:len(stream)-1]
	s := &recSink{}
	if _, err := p.Parse(append([]byte(nil), partial...), s); err != nil {
		t.Fatalf("stalled parse: %v", err)
	}
	if !p.InMessage() {
		t.Fatalf("expected the message to be in-flight (stalled), but it completed")
	}
	if p.compRef != nil {
		t.Fatalf("won-band fragmented message pooled compBuf (compRef != nil): off-pool invariant broken")
	}
}
