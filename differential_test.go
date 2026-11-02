package maws

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/proto"
)

const (
	diffReadLimit           = 4096
	diffCompressedReadLimit = 8192
)

type df struct {
	fin              bool
	rsv1, rsv2, rsv3 bool
	opcode           byte
	payload          []byte
	masked           bool
	lenForm          int
}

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

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

type diffMsg struct {
	mt   MessageType
	data []byte
}

type diffTerminal struct {
	kind string
	code int
}

type diffResult struct {
	messages []diffMsg
	pongs    [][]byte
	terminal diffTerminal
}

type diffVector struct {
	name    string
	deflate bool
	frames  []byte
}

type diffAddr struct{}

func (diffAddr) Network() string { return "diff" }
func (diffAddr) String() string  { return "diff" }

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

func runBlocking(corpus []byte, deflate bool) diffResult {
	tr := &replayConn{rd: bytes.NewReader(append([]byte(nil), corpus...))}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{
		maxMessageSize:           diffReadLimit,
		maxCompressedMessageSize: diffCompressedReadLimit,
		compression:              deflate,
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

// runBlockingWriteTo drains each message through messageReader.WriteTo (the
// io.Copy path) rather than ReadMessage's Read loop
func runBlockingWriteTo(corpus []byte, deflate bool) diffResult {
	tr := &replayConn{rd: bytes.NewReader(append([]byte(nil), corpus...))}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{
		maxMessageSize:           diffReadLimit,
		maxCompressedMessageSize: diffCompressedReadLimit,
		compression:              deflate,
	})
	var res diffResult
	for {
		mt, r, err := c.NextReader()
		if err != nil {
			res.terminal = blockingTerminal(err)
			break
		}
		var buf bytes.Buffer
		if _, err := r.(io.WriterTo).WriteTo(&buf); err != nil {
			res.terminal = blockingTerminal(err)
			break
		}
		res.messages = append(res.messages, diffMsg{mt: mt, data: append([]byte(nil), buf.Bytes()...)})
	}
	res.pongs = extractServerPongs(tr.written.Bytes())
	return res
}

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

func runProto(corpus []byte, deflate bool) diffResult {
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: deflate, ReadLimit: diffReadLimit, CompressedReadLimit: diffCompressedReadLimit})
	defer p.Close()
	sink := &recSink{}
	_, err := p.Parse(append([]byte(nil), corpus...), sink)
	return diffResult{
		messages: sink.messages,
		pongs:    sink.pings,
		terminal: protoTerminal(err),
	}
}

// runProtoChunked feeds the corpus to the push parser in chunk-sized slices to
// exercise the split-header and coalesce/MaskCopy paths a whole-corpus Parse never
// reaches. Parse consumes all input on success, so each chunk is fresh bytes
func runProtoChunked(corpus []byte, deflate bool, chunk func([]byte) [][]byte) diffResult {
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: deflate, ReadLimit: diffReadLimit, CompressedReadLimit: diffCompressedReadLimit})
	defer p.Close()
	sink := &recSink{}
	var err error
	for _, part := range chunk(append([]byte(nil), corpus...)) {
		if _, err = p.Parse(part, sink); err != nil {
			break
		}
	}
	return diffResult{
		messages: sink.messages,
		pongs:    sink.pings,
		terminal: protoTerminal(err),
	}
}

// byteChunks splits b into one-byte slices, the maximum-split boundary
func byteChunks(b []byte) [][]byte {
	out := make([][]byte, 0, len(b))
	for i := range b {
		out = append(out, b[i:i+1])
	}
	return out
}

// randChunks splits b into deterministic small chunks (1..7 bytes) driven by a
// seeded xorshift, so header/frame boundaries land at varied offsets
func randChunks(seed uint64) func([]byte) [][]byte {
	return func(b []byte) [][]byte {
		var out [][]byte
		x := seed | 1
		for i := 0; i < len(b); {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			n := int(x%7) + 1
			if i+n > len(b) {
				n = len(b) - i
			}
			out = append(out, b[i:i+n])
			i += n
		}
		return out
	}
}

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

func deflateBody(t testing.TB, src []byte) []byte {
	t.Helper()
	comp, err := pmd.PoolFor(nil).Compress(nil, src, defaultCompressionLevel)
	if err != nil {
		t.Fatalf("deflate: %v", err)
	}
	return append([]byte(nil), comp...)
}

func differentialVectors(t testing.TB) []diffVector {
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

	return []diffVector{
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

		{"close-normal", false, df{fin: true, opcode: opClose, masked: true, payload: closePayload(StatusNormalClosure, "bye")}.bytes()},
		{"close-empty", false, df{fin: true, opcode: opClose, masked: true, payload: nil}.bytes()},
		{"close-going-away", false, df{fin: true, opcode: opClose, masked: true, payload: closePayload(StatusGoingAway, "")}.bytes()},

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

		{"invalid-utf8", false, df{fin: true, opcode: opText, masked: true, payload: []byte{0xff, 0xfe}}.bytes()},
		{"truncated-utf8", false, df{fin: true, opcode: opText, masked: true, payload: []byte{0xc3}}.bytes()},

		{"close-bad-code", false, df{fin: true, opcode: opClose, masked: true, payload: closePayload(StatusCode(999), "x")}.bytes()},
		{"close-bad-reason-utf8", false, df{fin: true, opcode: opClose, masked: true, payload: append(closePayload(StatusNormalClosure, ""), 0xff)}.bytes()},
		{"close-1-byte", false, df{fin: true, opcode: opClose, masked: true, payload: []byte{0x03}}.bytes()},

		{"read-limit", false, df{fin: true, opcode: opBinary, masked: true, payload: makePayload(diffReadLimit + 1)}.bytes()},

		{"compressed-text", true, df{fin: true, rsv1: true, opcode: opText, masked: true, payload: compText}.bytes()},
		{"compressed-binary", true, df{fin: true, rsv1: true, opcode: opBinary, masked: true, payload: compBin}.bytes()},
		{"compressed-many-blocks", true, df{fin: true, rsv1: true, opcode: opBinary, masked: true, payload: flushPerByte(t, bytes.Repeat([]byte("a"), 512))}.bytes()},
		{"compressed-too-large", true, df{fin: true, rsv1: true, opcode: opBinary, masked: true, payload: deflateBody(t, make([]byte, diffReadLimit+1))}.bytes()},
		{"compressed-frag", true, cat(
			df{fin: false, rsv1: true, opcode: opText, masked: true, payload: compFrag[:half]}.bytes(),
			df{fin: true, opcode: opCont, masked: true, payload: compFrag[half:]}.bytes(),
		)},
	}

}

// TestDifferentialPullVsPush compares both drivers on the shared frame corpus
func TestDifferentialPullVsPush(t *testing.T) {
	for _, v := range differentialVectors(t) {
		t.Run(v.name, func(t *testing.T) {
			pull := runBlocking(v.frames, v.deflate)
			push := runProto(v.frames, v.deflate)
			compareDiff(t, pull, push)
			compareDiff(t, runBlockingWriteTo(v.frames, v.deflate), push)
			// Same corpus, split across Parse boundaries: the push parser must
			// decode identically byte-at-a-time and under a random chunker
			compareDiff(t, pull, runProtoChunked(v.frames, v.deflate, byteChunks))
			compareDiff(t, pull, runProtoChunked(v.frames, v.deflate, randChunks(0x9e3779b97f4a7c15)))
		})
	}
}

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
