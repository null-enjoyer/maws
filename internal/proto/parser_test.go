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
	"runtime/debug"
	"strings"
	"testing"

	"github.com/null-enjoyer/maws/internal/pool"
)

type wireFrame struct {
	fin     bool
	rsv1    bool
	rsv2    bool
	rsv3    bool
	opcode  byte
	payload []byte
	masked  bool
	lenForm int
}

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

type event struct {
	kind string
	typ  MessageType
	op   Opcode
	data []byte
}

type recSink struct {
	events  []event
	failOn  int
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

type outcome struct {
	events    []event
	protoErr  Status
	closeCode Status
	otherErr  error
}

func (o outcome) String() string {
	return fmt.Sprintf("events=%v protoErr=%d closeCode=%d otherErr=%v", o.events, o.protoErr, o.closeCode, o.otherErr)
}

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
		closeCode: 1005,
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

func TestUTF8FailFastFragmented(t *testing.T) {
	stream := cat(
		mc(false, opText, mustHex("cebae1bdb9cf83cebcceb5")).encode(),
		mc(false, opCont, mustHex("f4908080")).encode(),
		mc(true, opCont, mustHex("656469746564")).encode(),
	)
	runCase(t, srv, stream, outcome{protoErr: 1007})
}

func TestValidUTF8Boundary(t *testing.T) {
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

func incompressibleBytes(n int) []byte {
	b := make([]byte, n)
	x := uint32(0x12345678)
	for i := range b {
		x = x*1664525 + 1013904223
		b[i] = byte(x >> 24)
	}
	return b
}

func TestCompressedBufferRetentionBounded(t *testing.T) {
	for _, n := range []int{1 << 10, 100 << 10, 200 << 10} {
		comp := deflateBody(incompressibleBytes(n))
		p := NewParser(srvZip)
		for range 2 {
			if _, err := p.Parse(wireFrame{fin: true, opcode: opBinary, payload: comp, masked: true, rsv1: true}.encode(), &recSink{}); err != nil {
				t.Fatalf("parse %d: %v", n, err)
			}
			if p.compBuf != nil || p.compRef != nil || p.inflatedRef != nil {
				t.Fatalf("size %d: compressed storage kept after delivery (compBuf cap=%d)", n, cap(p.compBuf))
			}
		}
	}
}

func TestCompressedInvalidUTF8(t *testing.T) {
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
	stream := cat(
		wireFrame{fin: false, opcode: opText, payload: deflateBody([]byte("hi")), masked: true, rsv1: true}.encode(),
		wireFrame{fin: true, opcode: opCont, payload: []byte("x"), masked: true, rsv1: true}.encode(),
	)
	runCase(t, srvZip, stream, outcome{protoErr: 1002})
}

func TestRSV1WithoutNegotiation(t *testing.T) {
	stream := wireFrame{fin: true, opcode: opText, payload: []byte("hi"), masked: true, rsv1: true}.encode()
	runCase(t, srv, stream, outcome{protoErr: 1002})
}

func TestReadLimit(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 100}
	stream := mc(true, opBinary, bytes.Repeat([]byte{0x41}, 200)).encode()
	runCase(t, cfg, stream, outcome{protoErr: 1009})
}

func TestReadLimitFragmentedSum(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 100}
	stream := cat(
		mc(false, opBinary, bytes.Repeat([]byte{0x41}, 60)).encode(),
		mc(true, opCont, bytes.Repeat([]byte{0x42}, 60)).encode(),
	)
	runCase(t, cfg, stream, outcome{protoErr: 1009})
}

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
	payloadStart := &in[len(in)-len(body)]
	if gotPtr != payloadStart {
		t.Fatalf("single-frame message did not alias input (got %p want %p)", gotPtr, payloadStart)
	}
}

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

func TestSinkErrorPropagates(t *testing.T) {
	stream := mc(true, opText, []byte("hi")).encode()
	p := NewParser(srv)
	sink := &recSink{failOn: 1}
	_, err := p.Parse(append([]byte(nil), stream...), sink)
	if !errors.Is(err, errSinkBoom) {
		t.Fatalf("err = %v, want errSinkBoom", err)
	}
}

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

func TestLargeFramePartialPayload(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	stream := cat(mc(true, opBinary, body).encode(), mc(true, opClose, closePayload(1000, nil)).encode())
	runCase(t, srv, stream, outcome{
		events:    []event{msgEv(Binary, body)},
		closeCode: 1000,
	})
}

func closePayload(code int, reason []byte) []byte {
	if code < 0 {
		return nil
	}
	p := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(p, uint16(code))
	copy(p[2:], reason)
	return p
}

func randPayload(n int) []byte {
	r := rand.NewChaCha8([32]byte{1, 2, 3, 4, 5, 6, 7, 8})
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint64())
	}
	return b
}

func compressedFrame(payload []byte) []byte {
	return wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: deflateBody(payload), masked: true}.encode()
}

type deferralSink struct {
	t        *testing.T
	want     []byte
	backing  *byte
	snapshot []byte
	probeLen int
}

func (s *deferralSink) Message(_ MessageType, out []byte) error {
	s.backing = &out[0]
	s.snapshot = append([]byte(nil), out...)
	if !bytes.Equal(out, s.want) {
		s.t.Errorf("delivered out mismatch: len=%d want=%d", len(out), len(s.want))
	}
	if s.probeLen > 0 {
		if drawsBacking(s.probeLen, s.backing) != 0 {
			s.t.Errorf("inflated buffer recycled BEFORE delivery (use-after-return into the shared free-list)")
		}
	}
	return nil
}
func (s *deferralSink) Control(Opcode, []byte) error { return nil }

func TestDeflateInflatedDeferredRecycle(t *testing.T) {
	for _, size := range []int{1000, 4 << 10, 33000, 64 << 10, 64<<10 + 1, 96 << 10, 128 << 10} {
		testDeflateInflatedDeferredRecycle(t, size)
	}
}

func testDeflateInflatedDeferredRecycle(t *testing.T, size int) {
	payload := randPayload(size)
	frame := compressedFrame(payload)
	p := NewParser(Config{IsServer: true, Deflate: true})

	warm := &deferralSink{t: t, want: payload}
	for i := 0; i < 2; i++ {
		if _, err := p.Parse(append([]byte(nil), frame...), warm); err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
	}

	// The probe draws the same class the parser borrowed
	meas := &deferralSink{t: t, want: payload, probeLen: size}
	if _, err := p.Parse(append([]byte(nil), frame...), meas); err != nil {
		t.Fatalf("measured parse: %v", err)
	}
	if !bytes.Equal(meas.snapshot, payload) {
		t.Errorf("snapshot taken during delivery does not match payload (bytes corrupted)")
	}
	// The base tier is a sync.Pool, which drops items at random under -race
	switch n := drawsBacking(size, meas.backing); {
	case n > 1:
		t.Errorf("size %d: inflated buffer double-Put: same backing handed out %d times", size, n)
	case n == 0 && (size > 64<<10 || !raceEnabled):
		t.Errorf("size %d: delivered inflated buffer was not returned to the pool (no reuse / leaked)", size)
	}
}

// drawsBacking takes a few buffers of n's class from the pool, counts those
// backed by b, and returns them all. The compressed accumulator can share the
// class, and the base tier is not LIFO, so one draw is not enough.
func drawsBacking(n int, b *byte) int {
	var held []*[]byte
	found := 0
	for range 4 {
		p := pool.GetMsg(n)
		if &(*p)[:1][0] == b {
			found++
		}
		held = append(held, p)
	}
	for _, p := range held {
		pool.PutMsg(p)
	}
	return found
}

func TestDeflateInflatedGrownPath(t *testing.T) {
	const (
		smallSize = 128 << 10
		bigSize   = 256 << 10
	)
	small := randPayload(smallSize)
	big := randPayload(bigSize)
	p := NewParser(Config{IsServer: true, Deflate: true})

	if _, err := p.Parse(compressedFrame(small), &deferralSink{t: t, want: small}); err != nil {
		t.Fatalf("prime parse: %v", err)
	}

	meas := &deferralSink{t: t, want: big}
	if _, err := p.Parse(compressedFrame(big), meas); err != nil {
		t.Fatalf("grown parse: %v", err)
	}
	if !bytes.Equal(meas.snapshot, big) {
		t.Errorf("grown-path delivered bytes do not match the 256 KiB payload")
	}
	g1 := pool.GetMid(bigSize)
	g2 := pool.GetMid(bigSize)
	if &(*g1)[0] == meas.backing || &(*g2)[0] == meas.backing {
		t.Errorf("grown (fresh-make) inflated buffer was erroneously pooled")
	}
	pool.PutMid(g1)
	pool.PutMid(g2)
}

func deflateHeader(rsv1 bool, length uint64) []byte {
	b0 := byte(0x80 | opBinary)
	if rsv1 {
		b0 |= 0x40
	}
	out := []byte{b0, 0x80 | 127}
	var ext [8]byte
	binary.BigEndian.PutUint64(ext[:], length)
	out = append(out, ext[:]...)
	out = append(out, 0x37, 0xfa, 0x21, 0x3d)
	return out
}

func TestDeflateCompBufRespectsCompressedReadLimit(t *testing.T) {
	const readLimit = 256 << 10
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: readLimit, CompressedReadLimit: readLimit}

	const declared = 1 << 20
	prime := pool.GetMid(declared)
	pool.PutMid(prime)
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
		t.Errorf("reject case: midRetained changed %d -> %d - GetMid was called for a rejected length", before, after)
	}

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

func TestDeflateStalledMidBodyBoundedPin(t *testing.T) {
	const (
		readLimit = 256 << 10
		N         = 100
	)
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: readLimit, CompressedReadLimit: readLimit}
	bound := readLimit
	if pool.MaxMid < bound {
		bound = pool.MaxMid
	}
	body := deflateBody(incompressibleBytes(200 << 10))
	if len(body) < pool.MinMid || len(body) > readLimit {
		t.Fatalf("setup: compressed body %d not in [MinMid=%d, ReadLimit=%d]", len(body), pool.MinMid, readLimit)
	}
	frame := wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: body, masked: true}.encode()
	partial := frame[:len(frame)-1]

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

type discardSink struct{}

func (discardSink) Message(MessageType, []byte) error { return nil }
func (discardSink) Control(Opcode, []byte) error      { return nil }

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

func TestDeflateFragmentedCompBufAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race; the alloc gate runs without -race")
	}
	const size = 128 << 10
	payload := randPayload(size)
	comp := deflateBody(payload)
	single := wireFrame{fin: true, rsv1: true, opcode: opBinary, payload: comp, masked: true}.encode()
	frag := fragmentedCompressed(comp, 33)
	sink := discardSink{}

	measure := func(stream []byte) float64 {
		p := NewParser(Config{IsServer: true, Deflate: true})
		for i := 0; i < 3; i++ {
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

func TestDeflateFragmentedStaleSmallCompHint(t *testing.T) {
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: 16 << 20}
	smallPayload := randPayload(130 << 10)
	bigPayload := randPayload(600 << 10)
	smallComp := deflateBody(smallPayload)
	bigComp := deflateBody(bigPayload)
	if len(smallComp) < pool.MinMid {
		t.Fatalf("setup: small compressed body %d < MinMid %d (would not pool, no stale hint)", len(smallComp), pool.MinMid)
	}
	if len(bigComp) <= len(smallComp) {
		t.Fatalf("setup: big compressed body %d not > small %d (no grow forced)", len(bigComp), len(smallComp))
	}
	p := NewParser(cfg)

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

	s3 := &recSink{}
	if _, err := p.Parse(fragmentedCompressed(bigComp, 64), s3); err != nil {
		t.Fatalf("repeat big parse: %v", err)
	}
	if len(s3.events) != 1 || !bytes.Equal(s3.events[0].data, bigPayload) {
		t.Fatalf("repeat big message mis-delivered (pool corrupted by a grown-backing Put)")
	}
}

func TestDeflateFragmentedCompBufBounded(t *testing.T) {
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: 16 << 20}
	payload := randPayload(64 << 10)
	comp := deflateBody(payload)
	if len(comp) >= pool.MinMid {
		t.Fatalf("setup: 64 KiB compressed body %d >= MinMid %d", len(comp), pool.MinMid)
	}
	stream := fragmentedCompressed(comp, 16)
	p := NewParser(cfg)
	for i := 0; i < 3; i++ {
		s := &recSink{}
		if _, err := p.Parse(append([]byte(nil), stream...), s); err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
		if len(s.events) != 1 || !bytes.Equal(s.events[0].data, payload) {
			t.Fatalf("warmup %d mis-delivered", i)
		}
	}
	if p.compHint != len(comp) {
		t.Fatalf("compHint %d, want %d after same-size messages", p.compHint, len(comp))
	}
	partial := stream[:len(stream)-1]
	s := &recSink{}
	if _, err := p.Parse(append([]byte(nil), partial...), s); err != nil {
		t.Fatalf("stalled parse: %v", err)
	}
	if !p.InMessage() {
		t.Fatalf("expected the message to be in-flight (stalled), but it completed")
	}
	// A stalled message holds no more than the power-of-two growth of its size
	if got, bound := cap(p.compBuf), nextPow2(len(comp)); got > bound {
		t.Fatalf("stalled fragmented message holds compBuf cap %d, want <= %d", got, bound)
	}
}

// fragmentedData splits an uncompressed payload into nFrags masked frames (a
// data frame plus continuations, FIN only on the last), defeating the parser's
// alias/presize fast paths and forcing coalescing through msgBuf/growMsgBuf
func fragmentedData(payload []byte, nFrags int) []byte {
	if nFrags < 1 {
		nFrags = 1
	}
	chunk := (len(payload) + nFrags - 1) / nFrags
	if chunk < 1 {
		chunk = 1
	}
	var out []byte
	first := true
	for i := 0; i < len(payload); i += chunk {
		end := i + chunk
		if end > len(payload) {
			end = len(payload)
		}
		f := wireFrame{fin: end >= len(payload), masked: true, payload: payload[i:end]}
		if first {
			f.opcode = opBinary
			first = false
		} else {
			f.opcode = opCont
		}
		out = append(out, f.encode()...)
	}
	return out
}

// TestFragmentedMidReassemblyAllocs checks that a 256 KiB message delivered as
// many small continuation frames reassembles through the mid pool at ~0
// steady-state allocs (midRef, never bigRef), not bare-heap per message
func TestFragmentedMidReassemblyAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race; the alloc gate runs without -race")
	}
	const size = 256 << 10 // power-of-two -> exact mid size class (1<<18)
	payload := randPayload(size)
	frag := fragmentedData(payload, 64) // ~4 KiB continuation frames

	{
		p := NewParser(Config{IsServer: true})
		for i := 0; i < 3; i++ {
			s := &recSink{}
			if _, err := p.Parse(append([]byte(nil), frag...), s); err != nil {
				t.Fatalf("round %d: parse: %v", i, err)
			}
			if len(s.events) != 1 || s.events[0].typ != Binary || !bytes.Equal(s.events[0].data, payload) {
				t.Fatalf("round %d: fragmented 256 KiB message mis-delivered", i)
			}
		}
	}

	// Stalled mid-message (last frame withheld): the buffer is checked out from
	// the mid pool, not the big pool
	{
		p := NewParser(Config{IsServer: true})
		partial := frag[:len(frag)-1]
		if _, err := p.Parse(append([]byte(nil), partial...), &recSink{}); err != nil {
			t.Fatalf("stalled parse: %v", err)
		}
		if p.midRef == nil {
			t.Fatalf("256 KiB fragmented reassembly did not check out a pooled mid buffer (midRef == nil)")
		}
		if p.bigRef != nil {
			t.Fatalf("256 KiB fragmented reassembly used the big tier (bigRef != nil); expected mid tier")
		}
		if got := cap(p.msgBuf); got > pool.MaxMid {
			t.Fatalf("pooled msgBuf cap=%d exceeds MaxMid=%d", got, pool.MaxMid)
		}
	}

	// Steady-state alloc gate: after warmup the per-message GetMid is served from
	// the pool (prior buffer PutMid'd), so allocs/op collapses to ~0
	sink := discardSink{}
	measure := func(stream []byte) float64 {
		p := NewParser(Config{IsServer: true})
		for i := 0; i < 4; i++ {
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
	single := wireFrame{fin: true, opcode: opBinary, payload: payload, masked: true}.encode()
	singleAllocs := measure(single)
	fragAllocs := measure(frag)
	t.Logf("256 KiB: single-frame(alias) %.2f allocs/op, fragmented(64 frames, mid pool) %.2f allocs/op", singleAllocs, fragAllocs)
	if fragAllocs > 1 {
		t.Fatalf("fragmented 256 KiB reassembly %.2f allocs/op: mid pool not engaged for steady-state reuse (want ~0)", fragAllocs)
	}
}

// Compressed messages borrow pooled storage per message: steady traffic does not
// allocate and nothing stays with the parser after delivery. Mid-tier classes
// must fit the limit
func TestDeflateInflateBandAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation measurement is unreliable under -race")
	}
	for _, tc := range []struct {
		size, limit int
		pooled      bool
	}{
		{4 << 10, 0, true},
		{32<<10 + 1, 0, true},
		{33000, 40000, true},
		{64 << 10, 0, true},
		{64<<10 + 1, 0, true},
		{96 << 10, 0, true},
		{128<<10 - 1, 0, true},
		{256 << 10, 0, true},
		{96 << 10, 100 << 10, false},
	} {
		payload := randPayload(tc.size)
		fr := compressedFrame(payload)
		scratch := make([]byte, len(fr))
		p := NewParser(Config{IsServer: true, Deflate: true, ReadLimit: int64(tc.limit)})
		sink := &equalSink{t: t, want: payload}
		step := func() {
			copy(scratch, fr)
			if _, err := p.Parse(scratch, sink); err != nil {
				t.Fatal(err)
			}
		}
		step()
		step()
		allocs := testing.AllocsPerRun(20, step)
		if tc.pooled && allocs != 0 {
			t.Errorf("size=%d limit=%d: %.1f allocs/message, want 0", tc.size, tc.limit, allocs)
		}
		if !tc.pooled && tc.size > peakBufThreshold && allocs == 0 {
			t.Errorf("size=%d limit=%d: pooled despite a limit below MinMid", tc.size, tc.limit)
		}
		if p.inflatedRef != nil || p.compRef != nil || p.compBuf != nil {
			t.Errorf("size=%d limit=%d: inflate output retained after delivery", tc.size, tc.limit)
		}
	}
}

type equalSink struct {
	t    *testing.T
	want []byte
}

func (s *equalSink) Message(_ MessageType, out []byte) error {
	if !bytes.Equal(out, s.want) {
		s.t.Errorf("delivered len=%d, want %d bytes", len(out), len(s.want))
	}
	return nil
}
func (s *equalSink) Control(Opcode, []byte) error { return nil }

// Alternating sizes keep a hint near the recent peak, so smaller messages do
// not shrink the borrowed buffer below the next large one
func TestDeflateMixedSizesNoRegrowth(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation measurement is unreliable under -race")
	}
	var frames [][]byte
	var payloads [][]byte
	for _, n := range []int{4 << 10, 40 << 10, 1 << 10, 64 << 10, 16 << 10} {
		pl := randPayload(n)
		payloads = append(payloads, pl)
		frames = append(frames, compressedFrame(pl))
	}
	p := NewParser(Config{IsServer: true, Deflate: true})
	scratch := make([]byte, 80<<10)
	pass := func() {
		for i, fr := range frames {
			copy(scratch, fr)
			if _, err := p.Parse(scratch[:len(fr)], &equalSink{t: t, want: payloads[i]}); err != nil {
				t.Fatal(err)
			}
		}
	}
	pass()
	pass()
	if allocs := testing.AllocsPerRun(10, pass); allocs > float64(len(frames)) {
		t.Errorf("%.1f allocs per pass, want at most one sink per message", allocs)
	}
}

// The push parser bounds the accumulator by a compressed budget below its pooled
// class, matching the pull reader: at most one heap allocation of the budget
func TestSmallCompressedLimitBoundsAccumulator(t *testing.T) {
	// Keep the warmed output pool on one P and prevent GC from clearing it
	if !raceEnabled {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
	}
	for _, tc := range []struct {
		size  int
		limit int64
	}{{33000, 40000}, {600, 1000}} {
		payload := randPayload(tc.size)
		fr := compressedFrame(payload)
		half := len(fr) / 2
		scratch := make([]byte, len(fr))
		p := NewParser(Config{IsServer: true, Deflate: true, CompressedReadLimit: tc.limit})
		sink := &equalSink{t: t, want: payload}
		maxCap := 0
		step := func() {
			copy(scratch, fr)
			if _, err := p.Parse(scratch[:half], sink); err != nil {
				t.Fatal(err)
			}
			maxCap = max(maxCap, cap(p.compBuf))
			if _, err := p.Parse(scratch[half:], sink); err != nil {
				t.Fatal(err)
			}
		}
		step()
		step()
		if maxCap > int(tc.limit) {
			t.Fatalf("size %d limit %d: accumulator cap %d exceeds the budget", tc.size, tc.limit, maxCap)
		}
		if raceEnabled {
			continue
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		const n = 20
		for range n {
			step()
		}
		runtime.ReadMemStats(&after)
		allocs := float64(after.Mallocs-before.Mallocs) / n
		bytes := float64(after.TotalAlloc-before.TotalAlloc) / n
		if allocs > 1 || bytes > float64(tc.limit)*1.25+256 {
			t.Errorf("size %d limit %d: %.1f allocs, %.0f B per message, want at most 1 and the budget (plus Go size-class rounding)", tc.size, tc.limit, allocs, bytes)
		}
	}
}

func TestParserReportsPeerClose(t *testing.T) {
	p := NewParser(Config{IsServer: true})
	_, err := p.Parse(mc(true, 8, []byte{3, 233, 'b', 'y', 'e'}).encode(), &recSink{})
	var closed *CloseError
	if !errors.As(err, &closed) || closed.Code != 1001 || closed.Reason != "bye" || !strings.Contains(err.Error(), "1001") {
		t.Fatalf("peer close: %v", err)
	}
}

func TestParserFragmentedTextErrors(t *testing.T) {
	for _, tail := range [][]byte{{0xff}, {0xe2, 0x82}} {
		p := NewParser(Config{IsServer: true})
		sink := &recSink{}
		wire := cat(mc(false, 1, []byte("ok")).encode(), mc(true, 0, tail).encode())
		_, err := p.Parse(wire, sink)
		var pe *ProtocolError
		if !errors.As(err, &pe) || pe.Status != StatusInvalidPayload || !strings.Contains(err.Error(), "UTF-8") || sink.calls != 0 {
			t.Fatalf("tail %x: %v, callbacks %d", tail, err, sink.calls)
		}
	}
}

func TestClientParserInflatesAndReleasesOnError(t *testing.T) {
	payload := bytes.Repeat([]byte("hello"), 2048)
	for _, bad := range [][]byte{deflateBody([]byte{0xff}), {0xff}} {
		p := NewParser(Config{Deflate: true})
		sink := &recSink{}
		good := wireFrame{fin: true, opcode: 1, rsv1: true, payload: deflateBody(payload)}.encode()
		if _, err := p.Parse(good, sink); err != nil {
			t.Fatal(err)
		}
		if sink.calls != 1 || !bytes.Equal(sink.events[0].data, payload) {
			t.Fatal("invalid decoded message")
		}
		_, err := p.Parse(wireFrame{fin: true, opcode: 1, rsv1: true, payload: bad}.encode(), sink)
		var pe *ProtocolError
		if !errors.As(err, &pe) || sink.calls != 1 || p.inflatedRef != nil || p.compRef != nil {
			t.Fatalf("bad compressed message: %v, callbacks %d", err, sink.calls)
		}
	}
}
