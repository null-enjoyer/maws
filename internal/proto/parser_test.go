package proto

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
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
