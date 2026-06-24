package ws

// Differential test (audit H6). The library deliberately ships TWO protocol state
// machines that must make the IDENTICAL framing decisions: a PULL machine the
// blocking Conn drives (read.go + compress.go) and a PUSH machine the Engine
// drives (internal/proto). The triple-Autobahn harness exercises both end to end,
// but a future ONE-SIDED change could pass Autobahn on one runtime while diverging
// on the other. This test feeds the SAME crafted frame-byte vectors through BOTH
// machines and asserts they produce the identical observable result:
//
//   - the sequence of complete data messages (type + payload),
//   - the auto-pong replies (a received ping yields exactly one pong; a received
//     pong is silently ignored on both),
//   - and the terminal outcome (clean EOF / peer close with code / protocol error
//     with status code).
//
// Interleaved control frames, fragmentation, compression, masking, every protocol
// violation, the close-frame validation precedence, invalid UTF-8, and the read
// limit are all in the corpus, so a one-sided divergence in ANY of them flips one
// of the three comparisons.

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/proto"
)

// diffReadLimit is the read limit both machines run under, small enough that the
// "message too big" vector can exceed it while every other payload stays under it
// (compressed bodies decompress well below it too).
const diffReadLimit = 4096

// df builds one wire frame with full control over every header bit, so the corpus
// can include frames the frame codec would refuse to ENCODE (over-long control,
// non-minimal length, illegal RSV).
type df struct {
	fin              bool
	rsv1, rsv2, rsv3 bool
	opcode           byte
	payload          []byte
	masked           bool
	lenForm          int // 0 = minimal, 16 = force 2-byte, 64 = force 8-byte
}

// bytes serializes f, masking the payload in place when masked (client direction).
func (f df) bytes() []byte {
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
	body := append([]byte(nil), f.payload...)
	if f.masked {
		out = append(out, testMaskKey[:]...)
		frame.Mask(testMaskKey, 0, body)
	}
	return append(out, body...)
}

// cat concatenates frame byte slices into one corpus stream.
func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// diffMsg is one delivered data message (copied out of the per-call buffer).
type diffMsg struct {
	mt   MessageType
	data []byte
}

// diffTerminal is the normalized terminal outcome both machines are compared on.
type diffTerminal struct {
	kind string // "eof", "close", "protoerr", or "other:<err>"
	code int    // close/protocol-error status code (0 for eof/other)
}

// diffResult is the observable outcome of running one corpus through one machine.
type diffResult struct {
	messages []diffMsg
	pongs    [][]byte // ping payloads auto-ponged, in order
	terminal diffTerminal
}

// diffVector is one corpus entry. deflate selects whether permessage-deflate was
// negotiated (so the parsers accept RSV1 / inflate the body).
type diffVector struct {
	name    string
	deflate bool
	frames  []byte
}

// --- in-memory transport for the blocking machine -----------------------------

// diffAddr is a throwaway net.Addr for the in-memory transport.
type diffAddr struct{}

func (diffAddr) Network() string { return "diff" }
func (diffAddr) String() string  { return "diff" }

// replayConn is a net.Conn whose Read serves a fixed byte stream then EOFs, and
// whose Write captures the server's emitted frames (so the test can recover the
// auto-pong replies). It is single-goroutine (ReadMessage drives reads inline).
type replayConn struct {
	rd      *bytes.Reader
	written bytes.Buffer
}

func (c *replayConn) Read(p []byte) (int, error)         { return c.rd.Read(p) }
func (c *replayConn) Write(p []byte) (int, error)        { return c.written.Write(p) }
func (c *replayConn) Close() error                       { return nil }
func (c *replayConn) LocalAddr() net.Addr                { return diffAddr{} }
func (c *replayConn) RemoteAddr() net.Addr               { return diffAddr{} }
func (c *replayConn) SetDeadline(t time.Time) error      { return nil }
func (c *replayConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *replayConn) SetWriteDeadline(t time.Time) error { return nil }

// runBlocking drives the corpus through the blocking Conn read path and records
// the delivered messages, the auto-pong replies it emitted, and the terminal.
func runBlocking(corpus []byte, deflate bool) diffResult {
	tr := &replayConn{rd: bytes.NewReader(append([]byte(nil), corpus...))}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{
		maxMessageSize: diffReadLimit,
		compression:    deflate,
	})
	var res diffResult
	for {
		mt, data, err := c.ReadMessage()
		if err != nil {
			res.terminal = blockingTerminal(err)
			break
		}
		res.messages = append(res.messages, diffMsg{mt: mt, data: append([]byte(nil), data...)})
	}
	res.pongs = extractServerPongs(tr.written.Bytes())
	return res
}

// blockingTerminal normalizes a blocking read error to the comparison terminal.
// errUnexpectedEOF (the corpus ran out) maps to "eof"; a *closeError carries the
// peer code; the self-detected sentinels carry their RFC close code.
func blockingTerminal(err error) diffTerminal {
	var ce *closeError
	switch {
	case errors.Is(err, errUnexpectedEOF):
		return diffTerminal{kind: "eof"}
	case errors.As(err, &ce):
		return diffTerminal{kind: "close", code: int(ce.code)}
	case errors.Is(err, errReadLimit):
		return diffTerminal{kind: "protoerr", code: 1009}
	case errors.Is(err, errInvalidUTF8):
		return diffTerminal{kind: "protoerr", code: 1007}
	case errors.Is(err, errInvalidDeflate):
		return diffTerminal{kind: "protoerr", code: 1002}
	}
	var pe *protocolError
	if errors.As(err, &pe) {
		return diffTerminal{kind: "protoerr", code: 1002}
	}
	return diffTerminal{kind: "other:" + err.Error()}
}

// recSink records the push parser's events for comparison: each complete message
// (copied), and each received ping (the driver would auto-pong it; a received
// pong is ignored, matching the blocking machine's silent ignore).
type recSink struct {
	messages []diffMsg
	pings    [][]byte
}

func (s *recSink) Message(typ proto.MessageType, data []byte) error {
	mt := Text
	if typ == proto.Binary {
		mt = Binary
	}
	s.messages = append(s.messages, diffMsg{mt: mt, data: append([]byte(nil), data...)})
	return nil
}

func (s *recSink) Control(op proto.Opcode, data []byte) error {
	if op == proto.Ping {
		s.pings = append(s.pings, append([]byte(nil), data...))
	}
	return nil
}

// runProto drives the corpus through the push parser in a single Parse call and
// records the same observable outcome.
func runProto(corpus []byte, deflate bool) diffResult {
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: deflate, ReadLimit: diffReadLimit})
	sink := &recSink{}
	_, err := p.Parse(append([]byte(nil), corpus...), sink)
	return diffResult{
		messages: sink.messages,
		pongs:    sink.pings, // each received ping ⟹ one pong reply
		terminal: protoTerminal(err),
	}
}

// protoTerminal normalizes a Parse result to the comparison terminal. A nil error
// (the whole corpus was consumed with no close/violation) is "eof", matching the
// blocking machine running out of bytes.
func protoTerminal(err error) diffTerminal {
	if err == nil {
		return diffTerminal{kind: "eof"}
	}
	var ce *proto.CloseError
	var pe *proto.ProtocolError
	switch {
	case errors.As(err, &ce):
		return diffTerminal{kind: "close", code: int(ce.Code)}
	case errors.As(err, &pe):
		return diffTerminal{kind: "protoerr", code: int(pe.Status)}
	}
	return diffTerminal{kind: "other:" + err.Error()}
}

// extractServerPongs parses the server's emitted (unmasked) frames and returns the
// payloads of every pong it sent — i.e. the pings it auto-replied to, in order.
func extractServerPongs(b []byte) [][]byte {
	var pongs [][]byte
	for len(b) >= 2 {
		sz := frame.HeaderSize(b[0], b[1])
		if sz > len(b) {
			break
		}
		h, _, err := frame.DecodeHeader(b[:sz])
		if err != nil {
			break
		}
		end := sz + int(h.Length)
		if end > len(b) {
			break
		}
		if h.Opcode == frame.OpPong {
			pongs = append(pongs, append([]byte(nil), b[sz:end]...))
		}
		b = b[end:]
	}
	return pongs
}

// deflateBody compresses src with the no-context-takeover codec the connection
// uses, returning an RFC 7692 §7.2.1 message body (sync-flush tail stripped).
func deflateBody(t *testing.T, src []byte) []byte {
	t.Helper()
	comp, err := pmd.PoolFor(nil).Compress(nil, src, defaultCompressionLevel)
	if err != nil {
		t.Fatalf("deflate: %v", err)
	}
	return append([]byte(nil), comp...)
}

// TestDifferentialPullVsPush feeds each corpus vector through the blocking pull
// machine (read.go/compress.go) and the push parser (internal/proto) and asserts
// they agree on messages, auto-pong replies, and the terminal outcome.
func TestDifferentialPullVsPush(t *testing.T) {
	const (
		opCont   = byte(frame.OpContinuation)
		opText   = byte(frame.OpText)
		opBinary = byte(frame.OpBinary)
		opClose  = byte(frame.OpClose)
		opPing   = byte(frame.OpPing)
		opPong   = byte(frame.OpPong)
	)

	compText := deflateBody(t, []byte("the quick brown fox compresses well, fox fox fox"))
	compBin := deflateBody(t, []byte("binary-ish compressible payload payload payload"))
	compFrag := deflateBody(t, []byte("fragment one / fragment two / fragment three / four"))
	half := len(compFrag) / 2

	vectors := []diffVector{
		// --- valid data ---
		{"text-hello", false, df{fin: true, opcode: opText, masked: true, payload: []byte("hello")}.bytes()},
		{"binary", false, df{fin: true, opcode: opBinary, masked: true, payload: []byte{0x00, 0x01, 0x02, 0xff}}.bytes()},
		{"text-empty", false, df{fin: true, opcode: opText, masked: true, payload: nil}.bytes()},
		{"text-frag", false, cat(
			df{fin: false, opcode: opText, masked: true, payload: []byte("Hello, ")}.bytes(),
			df{fin: false, opcode: opCont, masked: true, payload: []byte("frag")}.bytes(),
			df{fin: true, opcode: opCont, masked: true, payload: []byte("mented!")}.bytes(),
		)},
		{"binary-frag", false, cat(
			df{fin: false, opcode: opBinary, masked: true, payload: []byte{1, 2, 3}}.bytes(),
			df{fin: true, opcode: opCont, masked: true, payload: []byte{4, 5, 6}}.bytes(),
		)},
		{"two-messages", false, cat(
			df{fin: true, opcode: opText, masked: true, payload: []byte("first")}.bytes(),
			df{fin: true, opcode: opBinary, masked: true, payload: []byte("second")}.bytes(),
		)},

		// --- interleaved control ---
		{"ping-then-text", false, cat(
			df{fin: true, opcode: opPing, masked: true, payload: []byte("hi")}.bytes(),
			df{fin: true, opcode: opText, masked: true, payload: []byte("data")}.bytes(),
		)},
		{"control-between-frags", false, cat(
			df{fin: false, opcode: opText, masked: true, payload: []byte("frag1")}.bytes(),
			df{fin: true, opcode: opPing, masked: true, payload: []byte("p")}.bytes(),
			df{fin: true, opcode: opCont, masked: true, payload: []byte("frag2")}.bytes(),
		)},
		{"pong-ignored", false, cat(
			df{fin: true, opcode: opPong, masked: true, payload: []byte("x")}.bytes(),
			df{fin: true, opcode: opText, masked: true, payload: []byte("data")}.bytes(),
		)},

		// --- clean close ---
		{"close-normal", false, df{fin: true, opcode: opClose, masked: true, payload: closePayload(StatusNormalClosure, "bye")}.bytes()},
		{"close-empty", false, df{fin: true, opcode: opClose, masked: true, payload: nil}.bytes()},
		{"close-going-away", false, df{fin: true, opcode: opClose, masked: true, payload: closePayload(StatusGoingAway, "")}.bytes()},

		// --- protocol violations -> close code ---
		{"rsv2-set", false, df{fin: true, rsv2: true, opcode: opText, masked: true, payload: []byte("x")}.bytes()},
		{"rsv3-set", false, df{fin: true, rsv3: true, opcode: opText, masked: true, payload: []byte("x")}.bytes()},
		{"reserved-opcode", false, df{fin: true, opcode: 0x03, masked: true, payload: []byte("x")}.bytes()},
		{"frag-control", false, df{fin: false, opcode: opPing, masked: true, payload: []byte("p")}.bytes()},
		{"control-too-long", false, df{fin: true, opcode: opPing, masked: true, payload: makePayload(126)}.bytes()},
		{"orphan-continuation", false, df{fin: true, opcode: opCont, masked: true, payload: []byte("x")}.bytes()},
		{"interleaved-data-opcode", false, cat(
			df{fin: false, opcode: opText, masked: true, payload: []byte("a")}.bytes(),
			df{fin: true, opcode: opText, masked: true, payload: []byte("b")}.bytes(),
		)},
		{"unmasked-from-client", false, df{fin: true, opcode: opText, masked: false, payload: []byte("x")}.bytes()},
		{"non-minimal-length", false, df{fin: true, opcode: opText, masked: true, payload: []byte("hi"), lenForm: 16}.bytes()},
		{"rsv1-without-negotiation", false, df{fin: true, rsv1: true, opcode: opText, masked: true, payload: []byte("x")}.bytes()},

		// --- invalid UTF-8 ---
		{"invalid-utf8", false, df{fin: true, opcode: opText, masked: true, payload: []byte{0xff, 0xfe}}.bytes()},
		{"truncated-utf8", false, df{fin: true, opcode: opText, masked: true, payload: []byte{0xc3}}.bytes()},

		// --- close-frame validation precedence ---
		{"close-bad-code", false, df{fin: true, opcode: opClose, masked: true, payload: closePayload(StatusCode(999), "x")}.bytes()},
		{"close-bad-reason-utf8", false, df{fin: true, opcode: opClose, masked: true, payload: append(closePayload(StatusNormalClosure, ""), 0xff)}.bytes()},
		{"close-1-byte", false, df{fin: true, opcode: opClose, masked: true, payload: []byte{0x03}}.bytes()},

		// --- read limit ---
		{"read-limit", false, df{fin: true, opcode: opBinary, masked: true, payload: makePayload(diffReadLimit + 1)}.bytes()},

		// --- permessage-deflate ---
		{"compressed-text", true, df{fin: true, rsv1: true, opcode: opText, masked: true, payload: compText}.bytes()},
		{"compressed-binary", true, df{fin: true, rsv1: true, opcode: opBinary, masked: true, payload: compBin}.bytes()},
		{"compressed-frag", true, cat(
			df{fin: false, rsv1: true, opcode: opText, masked: true, payload: compFrag[:half]}.bytes(),
			df{fin: true, opcode: opCont, masked: true, payload: compFrag[half:]}.bytes(),
		)},
	}

	for _, v := range vectors {
		v := v
		t.Run(v.name, func(t *testing.T) {
			pull := runBlocking(v.frames, v.deflate)
			push := runProto(v.frames, v.deflate)
			compareDiff(t, pull, push)
		})
	}
}

// compareDiff fails the test if the pull and push machines disagree on any of the
// three observables.
func compareDiff(t *testing.T, pull, push diffResult) {
	t.Helper()
	if pull.terminal != push.terminal {
		t.Errorf("terminal mismatch: pull=%+v push=%+v", pull.terminal, push.terminal)
	}
	if len(pull.messages) != len(push.messages) {
		t.Fatalf("message count mismatch: pull=%d push=%d", len(pull.messages), len(push.messages))
	}
	for i := range pull.messages {
		if pull.messages[i].mt != push.messages[i].mt {
			t.Errorf("message[%d] type mismatch: pull=%d push=%d", i, pull.messages[i].mt, push.messages[i].mt)
		}
		if !bytes.Equal(pull.messages[i].data, push.messages[i].data) {
			t.Errorf("message[%d] payload mismatch: pull=%q push=%q", i, pull.messages[i].data, push.messages[i].data)
		}
	}
	if len(pull.pongs) != len(push.pongs) {
		t.Fatalf("pong count mismatch: pull=%d push=%d", len(pull.pongs), len(push.pongs))
	}
	for i := range pull.pongs {
		if !bytes.Equal(pull.pongs[i], push.pongs[i]) {
			t.Errorf("pong[%d] mismatch: pull=%q push=%q", i, pull.pongs[i], push.pongs[i])
		}
	}
}
