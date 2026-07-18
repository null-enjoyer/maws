package maws

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"unicode/utf8"

	"github.com/null-enjoyer/maws/internal/frame"
)

var testMaskKey = [4]byte{0xAA, 0xBB, 0xCC, 0xDD}

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := ln.Accept()
		ch <- res{c, err}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	r := <-ch
	if r.err != nil {
		t.Fatalf("accept: %v", r.err)
	}
	return r.c, client
}

func rawPair(t *testing.T) (*Conn, net.Conn) {
	t.Helper()
	s, c := tcpPair(t)
	server := newConn(s, bufio.NewReader(s), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	t.Cleanup(func() { _ = s.Close(); _ = c.Close() })
	return server, c
}

func connPair(t *testing.T) (*Conn, *Conn) {
	t.Helper()
	s, c := tcpPair(t)
	server := newConn(s, bufio.NewReader(s), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	client := newConn(c, bufio.NewReader(c), false, connOpts{maxMessageSize: defaultMaxMessageSize})
	t.Cleanup(func() { _ = s.Close(); _ = c.Close() })
	return server, client
}

func frameBytes(fin bool, op frame.Opcode, mask bool, payload []byte) []byte {
	h := frame.Header{FIN: fin, Opcode: op, Length: int64(len(payload)), Masked: mask}
	if mask {
		h.MaskKey = testMaskKey
	}
	var hb [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hb[:], h)
	if err != nil {
		panic(err)
	}
	out := append([]byte(nil), hb[:n]...)
	body := append([]byte(nil), payload...)
	if mask {
		frame.Mask(h.MaskKey, 0, body)
	}
	return append(out, body...)
}

func writeFrame(t *testing.T, w io.Writer, fin bool, op frame.Opcode, mask bool, payload []byte) {
	t.Helper()
	if _, err := w.Write(frameBytes(fin, op, mask, payload)); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

func readFrame(t *testing.T, r *bufio.Reader) (frame.Header, []byte) {
	t.Helper()
	var hb [2]byte
	if _, err := io.ReadFull(r, hb[:]); err != nil {
		t.Fatalf("read frame header: %v", err)
	}
	sz := frame.HeaderSize(hb[0], hb[1])
	full := make([]byte, sz)
	full[0], full[1] = hb[0], hb[1]
	if sz > 2 {
		if _, err := io.ReadFull(r, full[2:]); err != nil {
			t.Fatalf("read frame header rest: %v", err)
		}
	}
	h, _, err := frame.DecodeHeader(full)
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	payload := make([]byte, h.Length)
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	if h.Masked {
		frame.Mask(h.MaskKey, 0, payload)
	}
	return h, payload
}

func closePayload(code StatusCode, reason string) []byte {
	p := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(p, uint16(code))
	copy(p[2:], reason)
	return p
}

func echoLoop(c *Conn) {
	for {
		typ, r, err := c.NextReader()
		if err != nil {
			return
		}
		w, err := c.NextWriter(typ)
		if err != nil {
			return
		}
		if _, err := io.Copy(w, r); err != nil {
			return
		}
		if err := w.Close(); err != nil {
			return
		}
	}
}

func TestEchoRoundTrip(t *testing.T) {
	server, client := connPair(t)
	go echoLoop(server)

	for _, typ := range []MessageType{Text, Binary} {
		msg := []byte("round trip payload")
		if err := client.WriteMessage(typ, msg); err != nil {
			t.Fatalf("WriteMessage(%d): %v", typ, err)
		}
		gotType, got, err := client.ReadMessage()
		if err != nil {
			t.Fatalf("ReadMessage: %v", err)
		}
		if gotType != typ {
			t.Fatalf("type = %d, want %d", gotType, typ)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("payload = %q, want %q", got, msg)
		}
	}
	_ = client.Close(StatusNormalClosure, "")
}

func TestEmptyMessage(t *testing.T) {
	server, client := rawPair(t)
	writeFrame(t, client, true, frame.OpText, true, nil)
	typ, data, err := server.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if typ != Text {
		t.Fatalf("type = %d, want Text", typ)
	}
	if data == nil || len(data) != 0 {
		t.Fatalf("payload = %v (len %d), want non-nil empty", data, len(data))
	}
}

func TestFragmentedMessage(t *testing.T) {
	server, client := rawPair(t)
	writeFrame(t, client, false, frame.OpText, true, []byte("Hello, "))
	writeFrame(t, client, false, frame.OpContinuation, true, []byte("frag"))
	writeFrame(t, client, true, frame.OpContinuation, true, []byte("mented!"))

	typ, data, err := server.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if typ != Text || string(data) != "Hello, fragmented!" {
		t.Fatalf("got (%d, %q), want (Text, %q)", typ, data, "Hello, fragmented!")
	}
}

func TestPingAutoPong(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpPing, true, []byte("hi"))
	writeFrame(t, client, true, frame.OpText, true, []byte("data"))

	typ, data, err := server.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if typ != Text || string(data) != "data" {
		t.Fatalf("got (%d, %q), want (Text, data)", typ, data)
	}
	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpPong || string(payload) != "hi" {
		t.Fatalf("got opcode %#x payload %q, want pong 'hi'", h.Opcode, payload)
	}
}

func TestControlInterleavedBetweenFragments(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, false, frame.OpText, true, []byte("frag1"))
	writeFrame(t, client, true, frame.OpPing, true, []byte("p"))
	writeFrame(t, client, true, frame.OpContinuation, true, []byte("frag2"))

	typ, data, err := server.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if typ != Text || string(data) != "frag1frag2" {
		t.Fatalf("got (%d, %q), want (Text, frag1frag2)", typ, data)
	}
	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpPong || string(payload) != "p" {
		t.Fatalf("got opcode %#x payload %q, want pong 'p'", h.Opcode, payload)
	}
}

func TestUnmaskedClientFrameRejected(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpText, false, []byte("hello"))
	_, _, err := server.ReadMessage()
	var pe *protocolError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want protocolError", err)
	}
	assertCloseCode(t, cr, StatusProtocolError)
}

func TestInvalidUTF8Rejected(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpText, true, []byte{0xff, 0xfe})
	_, _, err := server.ReadMessage()
	if !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("err = %v, want errInvalidUTF8", err)
	}
	assertCloseCode(t, cr, StatusInvalidPayload)
}

func TestControlFrameTooLong(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	if _, err := client.Write([]byte{0x89, 0xfe}); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, _, err := server.ReadMessage()
	var pe *protocolError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want protocolError", err)
	}
	assertCloseCode(t, cr, StatusProtocolError)
}

func TestReadLimitExceeded(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)
	server.SetReadLimit(4)

	writeFrame(t, client, true, frame.OpBinary, true, []byte("123456789"))
	_, _, err := server.ReadMessage()
	if !errors.Is(err, errReadLimit) {
		t.Fatalf("err = %v, want errReadLimit", err)
	}
	assertCloseCode(t, cr, StatusMessageTooBig)
}

func TestCloseHandshakePeerInitiated(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpClose, true, closePayload(StatusNormalClosure, "bye"))
	_, _, err := server.ReadMessage()
	if got := CloseStatus(err); got != StatusNormalClosure {
		t.Fatalf("CloseStatus = %d, want 1000", got)
	}
	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpClose {
		t.Fatalf("echo opcode %#x, want close", h.Opcode)
	}
	code := binary.BigEndian.Uint16(payload[:2])
	if code != uint16(StatusNormalClosure) || len(payload) != 2 {
		t.Fatalf("echo payload code=%d len=%d, want 1000 with no reason", code, len(payload))
	}
}

func TestCloseHandshakeServerInitiated(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	if err := server.Close(StatusNormalClosure, "bye"); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := server.Close(StatusNormalClosure, "bye"); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := server.WriteMessage(Text, []byte("x")); !errors.Is(err, errCloseSent) {
		t.Fatalf("WriteMessage after close = %v, want errCloseSent", err)
	}

	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpClose {
		t.Fatalf("opcode %#x, want close", h.Opcode)
	}
	if code := binary.BigEndian.Uint16(payload[:2]); code != uint16(StatusNormalClosure) || string(payload[2:]) != "bye" {
		t.Fatalf("close payload = %d/%q, want 1000/bye", code, payload[2:])
	}

	writeFrame(t, client, true, frame.OpClose, true, closePayload(StatusNormalClosure, ""))
	_, _, err := server.ReadMessage()
	if got := CloseStatus(err); got != StatusNormalClosure {
		t.Fatalf("CloseStatus = %d, want 1000", got)
	}
}

func TestCloseEmptyPayloadIsNoStatus(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpClose, true, nil)
	_, _, err := server.ReadMessage()
	if got := CloseStatus(err); got != statusNoStatusReceived {
		t.Fatalf("CloseStatus = %d, want 1005", got)
	}
	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpClose || len(payload) != 0 {
		t.Fatalf("echo = opcode %#x len %d, want empty close", h.Opcode, len(payload))
	}
}

func TestCloseInvalidCodeRejected(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpClose, true, closePayload(StatusCode(999), "x"))
	_, _, err := server.ReadMessage()
	var pe *protocolError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want protocolError", err)
	}
	assertCloseCode(t, cr, StatusProtocolError)
}

func TestCloseSendInvalidCodeRejected(t *testing.T) {
	for _, code := range []StatusCode{999, 1004, 1006, 1015, 1016, 2000, 5000} {
		server, _ := rawPair(t)
		if err := server.Close(code, "x"); !errors.Is(err, ErrInvalidCloseCode) {
			t.Fatalf("Close(%d) = %v, want ErrInvalidCloseCode", code, err)
		}
		// A rejected code never touched the wire, so a valid Close still succeeds
		if err := server.Close(StatusNormalClosure, "bye"); err != nil {
			t.Fatalf("Close(1000) after rejected code = %v, want nil", err)
		}
	}
}

func TestCloseSendMirrorsReceivableSet(t *testing.T) {
	// 1012, 1013, and 1014 must stay sendable (not capped at 1013)
	for _, code := range []StatusCode{1000, 1011, 1012, 1013, 1014, 3000, 4999} {
		server, client := rawPair(t)
		cr := bufio.NewReader(client)
		if err := server.Close(code, ""); err != nil {
			t.Fatalf("Close(%d) = %v, want nil", code, err)
		}
		h, payload := readFrame(t, cr)
		if h.Opcode != frame.OpClose {
			t.Fatalf("opcode %#x, want close", h.Opcode)
		}
		if got := StatusCode(binary.BigEndian.Uint16(payload[:2])); got != code {
			t.Fatalf("sent code = %d, want %d", got, code)
		}
	}
}

func TestCloseLongReasonTruncated(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	// 122 ASCII bytes then a 3-byte rune: the 123-byte ceiling lands on the rune's
	// second byte, so truncation must back off to byte 122 to stay valid UTF-8
	reason := ""
	for i := 0; i < 122; i++ {
		reason += "a"
	}
	reason += "世" // 3 bytes -> 125 total, boundary at 123 is mid-rune
	if len(reason) <= maxCloseReason {
		t.Fatalf("test reason %d bytes, want > %d", len(reason), maxCloseReason)
	}

	if err := server.Close(StatusNormalClosure, reason); err != nil {
		t.Fatalf("Close: %v", err)
	}
	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpClose {
		t.Fatalf("opcode %#x, want close", h.Opcode)
	}
	if len(payload) > frame.MaxControlPayload {
		t.Fatalf("close payload %d bytes, want <= %d", len(payload), frame.MaxControlPayload)
	}
	if code := StatusCode(binary.BigEndian.Uint16(payload[:2])); code != StatusNormalClosure {
		t.Fatalf("code = %d, want 1000", code)
	}
	got := payload[2:]
	if !utf8.Valid(got) {
		t.Fatalf("truncated reason is not valid UTF-8: %x", got)
	}
	if len(got) > maxCloseReason {
		t.Fatalf("truncated reason %d bytes, want <= %d", len(got), maxCloseReason)
	}
	if !bytes.HasPrefix([]byte(reason), got) {
		t.Fatal("truncated reason is not a prefix of the original")
	}
	if len(got) != 122 {
		t.Fatalf("truncated reason = %d bytes, want 122 (backed off from mid-rune)", len(got))
	}
}

func TestCloseStatusNonClose(t *testing.T) {
	if got := CloseStatus(nil); got != StatusNoClose {
		t.Fatalf("CloseStatus(nil) = %d, want sentinel", got)
	}
	if got := CloseStatus(io.EOF); got != StatusNoClose {
		t.Fatalf("CloseStatus(io.EOF) = %d, want sentinel", got)
	}
	if got := CloseStatus(errReadLimit); got != StatusNoClose {
		t.Fatalf("CloseStatus(errReadLimit) = %d, want sentinel", got)
	}
}

func TestNextWriterFragments(t *testing.T) {
	s, c := tcpPair(t)
	server := newConn(s, bufio.NewReader(s), true, connOpts{writeBufferSize: 4, maxMessageSize: defaultMaxMessageSize})
	t.Cleanup(func() { _ = s.Close(); _ = c.Close() })
	cr := bufio.NewReader(c)

	go func() {
		w, err := server.NextWriter(Binary)
		if err != nil {
			return
		}
		_, _ = w.Write([]byte("ABCDEFGHIJ"))
		_ = w.Close()
	}()

	var got []byte
	var lens []int
	var opcodes []frame.Opcode
	for {
		h, payload := readFrame(t, cr)
		got = append(got, payload...)
		lens = append(lens, len(payload))
		opcodes = append(opcodes, h.Opcode)
		if h.FIN {
			break
		}
	}
	if string(got) != "ABCDEFGHIJ" {
		t.Fatalf("reassembled = %q, want ABCDEFGHIJ", got)
	}
	if len(lens) != 3 || lens[0] != 4 || lens[1] != 4 || lens[2] != 2 {
		t.Fatalf("fragment lengths = %v, want [4 4 2]", lens)
	}
	if opcodes[0] != frame.OpBinary || opcodes[1] != frame.OpContinuation || opcodes[2] != frame.OpContinuation {
		t.Fatalf("opcodes = %v, want [binary cont cont]", opcodes)
	}
}

func TestLargeStreamedMessage(t *testing.T) {
	server, client := rawPair(t)

	const frags = 8
	const fragSize = 64 << 10
	const total = frags * fragSize
	want := make([]byte, total)
	for i := range want {
		want[i] = byte(i)
	}

	go func() {
		for i := 0; i < frags; i++ {
			op := frame.OpContinuation
			if i == 0 {
				op = frame.OpBinary
			}
			fin := i == frags-1
			_, _ = client.Write(frameBytes(fin, op, true, want[i*fragSize:(i+1)*fragSize]))
		}
	}()

	typ, r, err := server.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	if typ != Binary {
		t.Fatalf("type = %d, want Binary", typ)
	}
	got := make([]byte, 0, total)
	buf := make([]byte, 4096)
	for {
		n, rerr := r.Read(buf)
		got = append(got, buf[:n]...)
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("Read: %v", rerr)
		}
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed %d bytes, mismatch with want (%d)", len(got), len(want))
	}
}

func assertCloseCode(t *testing.T, cr *bufio.Reader, want StatusCode) {
	t.Helper()
	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpClose {
		t.Fatalf("response opcode %#x, want close", h.Opcode)
	}
	if len(payload) < 2 {
		t.Fatalf("close payload too short: %v", payload)
	}
	if code := StatusCode(binary.BigEndian.Uint16(payload[:2])); code != want {
		t.Fatalf("close code = %d, want %d", code, want)
	}
}
