package ws

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
)

// httpToWS rewrites an httptest "http://host" base URL to its "ws://host" form.
func httpToWS(httpURL string) string { return "ws" + strings.TrimPrefix(httpURL, "http") }

// echoUpgradeServer stands up an httptest server whose handler upgrades every
// request with the given compression policy and runs the shared echo loop, so a
// dialed *Conn can be exercised end to end against the real server runtime.
func echoUpgradeServer(t *testing.T, compression bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := &Upgrader{OriginPatterns: []string{"*"}, Compression: compression}
		c, err := up.Upgrade(w, r)
		if err != nil {
			return // Upgrade already wrote the HTTP error.
		}
		defer c.CloseNow()
		echoLoop(c)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// rawServer starts a TCP listener that hands each accepted connection to handle
// (in its own goroutine) and returns the "ws://" URL pointing at it. handle owns
// the raw transport: it reads the client's GET handshake and writes whatever
// response the test wants to probe. It MUST NOT call t.Fatal* (wrong goroutine);
// it reports failures through channels or t.Error.
func rawServer(t *testing.T, handle func(conn net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		handle(conn)
	}()
	return "ws://" + ln.Addr().String() + "/"
}

// handshakeResponse builds a well-formed 101 response (correct Sec-WebSocket-
// Accept for key) with optional extra header lines (each "\r\n"-terminated)
// inserted before the terminating blank line — used to inject an unsolicited
// subprotocol or extension.
func handshakeResponse(key, extraHeaders string) string {
	return "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + httphead.ComputeAcceptKey(key) + "\r\n" +
		extraHeaders + "\r\n"
}

// readFrameSafe reads and unmasks one frame from r without failing the test (safe
// to call from a server goroutine), returning the decoded header and payload.
func readFrameSafe(r *bufio.Reader) (frame.Header, []byte, error) {
	var hb [2]byte
	if _, err := io.ReadFull(r, hb[:]); err != nil {
		return frame.Header{}, nil, err
	}
	sz := frame.HeaderSize(hb[0], hb[1])
	full := make([]byte, sz)
	full[0], full[1] = hb[0], hb[1]
	if sz > 2 {
		if _, err := io.ReadFull(r, full[2:]); err != nil {
			return frame.Header{}, nil, err
		}
	}
	h, _, err := frame.DecodeHeader(full)
	if err != nil {
		return frame.Header{}, nil, err
	}
	payload := make([]byte, h.Length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return frame.Header{}, nil, err
	}
	if h.Masked {
		frame.Mask(h.MaskKey, 0, payload)
	}
	return h, payload, nil
}

// readClientGET reads the dialer's GET handshake request from br, returning the
// Sec-WebSocket-Key (or "" on failure).
func readClientGET(br *bufio.Reader) (*http.Request, string) {
	req, err := http.ReadRequest(br)
	if err != nil {
		return nil, ""
	}
	return req, req.Header.Get("Sec-WebSocket-Key")
}

func TestDialEchoRoundTrip(t *testing.T)            { testDialEcho(t, false) }
func TestDialEchoRoundTripCompression(t *testing.T) { testDialEcho(t, true) }

// testDialEcho dials the echo server (optionally with permessage-deflate) and
// drives a text echo, a binary echo, a client ping (proving the masking control
// path, since an unmasked client frame would be 1002'd by the server), and a
// clean close handshake.
func testDialEcho(t *testing.T, compression bool) {
	srv := echoUpgradeServer(t, compression)

	d := &Dialer{Compression: compression, HandshakeTimeout: 5 * time.Second}
	c, resp, err := d.Dial(context.Background(), httpToWS(srv.URL))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	defer c.CloseNow()

	// Text echo.
	if err := c.WriteMessage(Text, []byte("hello")); err != nil {
		t.Fatalf("write text: %v", err)
	}
	typ, data, err := c.ReadMessage()
	if err != nil || typ != Text || string(data) != "hello" {
		t.Fatalf("text echo = (%d,%q,%v), want (Text,\"hello\",nil)", typ, data, err)
	}

	// Binary echo.
	bin := []byte{0, 1, 2, 3, 0xff, 0xfe}
	if err := c.WriteMessage(Binary, bin); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	typ, data, err = c.ReadMessage()
	if err != nil || typ != Binary || !bytes.Equal(data, bin) {
		t.Fatalf("binary echo = (%d,%v,%v), want (Binary,%v,nil)", typ, data, err, bin)
	}

	// Client ping: the server auto-replies a pong and keeps echoing. A following
	// text echo confirms the masked control frame was accepted.
	if err := c.Ping([]byte("pinger")); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if err := c.WriteMessage(Text, []byte("after-ping")); err != nil {
		t.Fatalf("write after ping: %v", err)
	}
	typ, data, err = c.ReadMessage()
	if err != nil || typ != Text || string(data) != "after-ping" {
		t.Fatalf("post-ping echo = (%d,%q,%v)", typ, data, err)
	}

	// Clean close handshake: the server echoes our Close, surfaced as a 1000 read
	// error.
	if err := c.Close(StatusNormalClosure, ""); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, _, err := c.ReadMessage(); CloseStatus(err) != StatusNormalClosure {
		t.Fatalf("close status = %d (err %v), want %d", CloseStatus(err), err, StatusNormalClosure)
	}
}

// TestDialClientPingMasked asserts the dialed Conn masks an outbound control
// frame (RFC 6455 §5.3): a raw server reads the ping off the wire and checks it.
func TestDialClientPingMasked(t *testing.T) {
	type res struct {
		h   frame.Header
		err error
	}
	resCh := make(chan res, 1)
	url := rawServer(t, func(conn net.Conn) {
		defer conn.Close()
		br := bufio.NewReader(conn)
		_, key := readClientGET(br)
		if key == "" {
			resCh <- res{err: errors.New("no key")}
			return
		}
		if _, err := io.WriteString(conn, handshakeResponse(key, "")); err != nil {
			resCh <- res{err: err}
			return
		}
		h, _, err := readFrameSafe(br)
		resCh <- res{h: h, err: err}
	})

	c, _, err := Dial(context.Background(), url)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.CloseNow()
	if err := c.Ping([]byte("pinger")); err != nil {
		t.Fatalf("ping: %v", err)
	}
	r := <-resCh
	if r.err != nil {
		t.Fatalf("server read frame: %v", r.err)
	}
	if !r.h.Masked {
		t.Fatal("client control frame was not masked")
	}
	if r.h.Opcode != frame.OpPing {
		t.Fatalf("opcode = %#x, want ping", r.h.Opcode)
	}
}

// TestDialBadAccept rejects a server whose Sec-WebSocket-Accept does not match
// the offered key (byte-exact validation), while still surfacing the *Response.
func TestDialBadAccept(t *testing.T) {
	url := rawServer(t, func(conn net.Conn) {
		defer conn.Close()
		br := bufio.NewReader(conn)
		if _, key := readClientGET(br); key == "" {
			return
		}
		// 24-char base64 of 16 zero bytes: well-formed but wrong value.
		_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: websocket\r\nConnection: Upgrade\r\n"+
			"Sec-WebSocket-Accept: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n")
		time.Sleep(50 * time.Millisecond)
	})

	c, resp, err := Dial(context.Background(), url)
	if !errors.Is(err, ErrBadHandshake) {
		t.Fatalf("err = %v, want ErrBadHandshake", err)
	}
	if c != nil {
		t.Fatal("Conn returned on bad handshake")
	}
	if resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("resp = %v, want a 101 response for inspection", resp)
	}
}

// TestDialUnsolicitedSubprotocol rejects a server that selects a subprotocol the
// client never offered.
func TestDialUnsolicitedSubprotocol(t *testing.T) {
	url := rawServer(t, func(conn net.Conn) {
		defer conn.Close()
		br := bufio.NewReader(conn)
		_, key := readClientGET(br)
		if key == "" {
			return
		}
		_, _ = io.WriteString(conn, handshakeResponse(key, "Sec-WebSocket-Protocol: chat\r\n"))
		time.Sleep(50 * time.Millisecond)
	})

	c, _, err := Dial(context.Background(), url) // offers no subprotocols
	if !errors.Is(err, ErrBadHandshake) {
		t.Fatalf("err = %v, want ErrBadHandshake", err)
	}
	if c != nil {
		t.Fatal("Conn returned on unsolicited subprotocol")
	}
}

// TestDialMaskedServerFrameRejected mirrors TestUnmaskedClientFrameRejected for
// the client direction: a masked DATA frame from the server is illegal, so the
// client's ReadMessage fails and it emits close 1002.
func TestDialMaskedServerFrameRejected(t *testing.T) {
	closeCh := make(chan StatusCode, 1)
	url := rawServer(t, func(conn net.Conn) {
		defer conn.Close()
		br := bufio.NewReader(conn)
		_, key := readClientGET(br)
		if key == "" {
			closeCh <- StatusNoClose
			return
		}
		if _, err := io.WriteString(conn, handshakeResponse(key, "")); err != nil {
			closeCh <- StatusNoClose
			return
		}
		// A masked text frame is illegal from a server (RFC 6455 §5.1).
		if _, err := conn.Write(frameBytes(true, frame.OpText, true, []byte("oops"))); err != nil {
			closeCh <- StatusNoClose
			return
		}
		// The client should answer with a (masked) close 1002.
		h, payload, err := readFrameSafe(br)
		if err != nil || h.Opcode != frame.OpClose || len(payload) < 2 {
			closeCh <- StatusNoClose
			return
		}
		closeCh <- StatusCode(binary.BigEndian.Uint16(payload[:2]))
	})

	c, _, err := Dial(context.Background(), url)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.CloseNow()

	_, _, err = c.ReadMessage()
	var pe *protocolError
	if !errors.As(err, &pe) {
		t.Fatalf("ReadMessage err = %v, want protocolError", err)
	}
	if code := <-closeCh; code != StatusProtocolError {
		t.Fatalf("client close code = %d, want %d", code, StatusProtocolError)
	}
}
