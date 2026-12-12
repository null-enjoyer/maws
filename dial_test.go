package maws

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

func httpToWS(httpURL string) string { return "ws" + strings.TrimPrefix(httpURL, "http") }

func echoUpgradeServer(t *testing.T, compression bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := &Upgrader{OriginPatterns: []string{"*"}, Compression: compression}
		c, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.CloseNow()
		echoLoop(c)
	}))
	t.Cleanup(srv.Close)
	return srv
}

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

func handshakeResponse(key, extraHeaders string) string {
	return "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + httphead.ComputeAcceptKey(key) + "\r\n" +
		extraHeaders + "\r\n"
}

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

func readClientGET(br *bufio.Reader) (*http.Request, string) {
	req, err := http.ReadRequest(br)
	if err != nil {
		return nil, ""
	}
	return req, req.Header.Get("Sec-WebSocket-Key")
}

func TestDialEchoRoundTrip(t *testing.T)            { testDialEcho(t, false) }
func TestDialEchoRoundTripCompression(t *testing.T) { testDialEcho(t, true) }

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

	if err := c.WriteMessage(Text, []byte("hello")); err != nil {
		t.Fatalf("write text: %v", err)
	}
	typ, data, err := c.ReadMessage()
	if err != nil || typ != Text || string(data) != "hello" {
		t.Fatalf("text echo = (%d,%q,%v), want (Text,\"hello\",nil)", typ, data, err)
	}

	bin := []byte{0, 1, 2, 3, 0xff, 0xfe}
	if err := c.WriteMessage(Binary, bin); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	typ, data, err = c.ReadMessage()
	if err != nil || typ != Binary || !bytes.Equal(data, bin) {
		t.Fatalf("binary echo = (%d,%v,%v), want (Binary,%v,nil)", typ, data, err, bin)
	}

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

	if err := c.Close(StatusNormalClosure, ""); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, _, err := c.ReadMessage(); CloseStatus(err) != StatusNormalClosure {
		t.Fatalf("close status = %d (err %v), want %d", CloseStatus(err), err, StatusNormalClosure)
	}
}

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

func TestDialBadAccept(t *testing.T) {
	url := rawServer(t, func(conn net.Conn) {
		defer conn.Close()
		br := bufio.NewReader(conn)
		if _, key := readClientGET(br); key == "" {
			return
		}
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

	c, _, err := Dial(context.Background(), url)
	if !errors.Is(err, ErrBadHandshake) {
		t.Fatalf("err = %v, want ErrBadHandshake", err)
	}
	if c != nil {
		t.Fatal("Conn returned on unsolicited subprotocol")
	}
}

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
		if _, err := conn.Write(frameBytes(true, frame.OpText, true, []byte("oops"))); err != nil {
			closeCh <- StatusNoClose
			return
		}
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

func TestDialRequestAndNegotiation(t *testing.T) {
	requests := make(chan *http.Request, 1)
	url := rawServer(t, func(nc net.Conn) {
		defer nc.Close()
		req, key := readClientGET(bufio.NewReader(nc))
		requests <- req
		if key != "" {
			_, _ = io.WriteString(nc, handshakeResponse(key, "Sec-WebSocket-Protocol: chat\r\n"))
		}
	})
	d := Dialer{
		Host:             "chat.example.org",
		Subprotocols:     []string{"events", "chat"},
		HandshakeTimeout: 5 * time.Second,
		Header: http.Header{
			"host":                   {"ignored.example.org"},
			"Sec-WebSocket-Protocol": {"ignored"},
			"X-Trace":                {"one", "two"},
		},
	}
	c, _, err := d.Dial(t.Context(), url+"room%2Fname?token=a%2Bb")
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	req := <-requests
	if req.Host != d.Host || req.RequestURI != "/room%2Fname?token=a%2Bb" {
		t.Fatalf("unexpected request: %s %s", req.Host, req.RequestURI)
	}
	if got := strings.Join(req.Header.Values("Sec-WebSocket-Protocol"), ","); got != "events, chat" || c.Subprotocol() != "chat" {
		t.Fatalf("offered %q, selected %q", got, c.Subprotocol())
	}
	if got := strings.Join(req.Header.Values("X-Trace"), ","); got != "one,two" {
		t.Fatalf("X-Trace = %q", got)
	}
}

func TestDialRejectsInvalidSwitchingProtocols(t *testing.T) {
	for _, tc := range []struct {
		name, remove, extra string
		compression         bool
	}{
		{"missing connection", "Connection: Upgrade\r\n", "", false},
		{"missing upgrade", "Upgrade: websocket\r\n", "", false},
		{"multiple protocols", "", "Sec-WebSocket-Protocol: chat, events\r\n", false},
		{"unsolicited compression", "", "Sec-WebSocket-Extensions: permessage-deflate\r\n", false},
		{"unknown extension", "", "Sec-WebSocket-Extensions: unknown\r\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			url := rawServer(t, func(nc net.Conn) {
				defer nc.Close()
				_, key := readClientGET(bufio.NewReader(nc))
				resp := handshakeResponse(key, tc.extra)
				_, _ = io.WriteString(nc, strings.Replace(resp, tc.remove, "", 1))
			})
			d := Dialer{Subprotocols: []string{"chat", "events"}, Compression: tc.compression, HandshakeTimeout: 5 * time.Second}
			c, resp, err := d.Dial(t.Context(), url)
			if c != nil {
				c.CloseNow()
				t.Fatal("unexpected upgrade")
			}
			if !errors.Is(err, ErrBadHandshake) || resp == nil || resp.StatusCode != 101 {
				t.Fatalf("response %v, error %v", resp, err)
			}
		})
	}
}

func TestDialInvalidURLBeforeTransport(t *testing.T) {
	d := Dialer{NetDial: func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("dialed before validating URL")
		return nil, nil
	}}
	for _, url := range []string{"http://example.org", "ws://[::1"} {
		if _, _, err := d.Dial(t.Context(), url); err == nil {
			t.Fatalf("accepted %q", url)
		}
		if _, _, err := d.DialConn(t.Context(), nil, url); err == nil {
			t.Fatalf("DialConn accepted %q", url)
		}
	}
}

func TestClientStreamingWriterMasksFragments(t *testing.T) {
	srv := echoUpgradeServer(t, false)
	d := Dialer{WriteBufferSize: 32, HandshakeTimeout: 5 * time.Second}
	c, _, err := d.Dial(t.Context(), httpToWS(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err := c.NetConn().SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	w, err := c.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{0, 1, 2, 3, 255}, 123)
	if _, err = w.Write(want); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	typ, got, err := c.ReadMessage()
	if err != nil || typ != Binary || !bytes.Equal(got, want) {
		t.Fatalf("echo type %v, length %d, error %v", typ, len(got), err)
	}
}

func TestDialTransportFailures(t *testing.T) {
	dialErr := errors.New("dial unavailable")
	d := Dialer{NetDial: func(context.Context, string, string) (net.Conn, error) { return nil, dialErr }}
	if _, _, err := d.Dial(t.Context(), "ws://example.org"); !errors.Is(err, dialErr) {
		t.Fatalf("dial error: %v", err)
	}
	for _, badHost := range []bool{false, true} {
		tr := &handshakeCaptureConn{err: io.ErrClosedPipe}
		d.NetDial = func(context.Context, string, string) (net.Conn, error) { return tr, nil }
		if badHost {
			d.Host = "invalid\nhost"
		}
		c, resp, err := d.Dial(t.Context(), "ws://example.org")
		if err == nil || c != nil || resp != nil || !tr.closed {
			t.Fatalf("bad host %v: transport closed=%v, error %v", badHost, tr.closed, err)
		}
		if errors.Is(err, io.ErrClosedPipe) == badHost {
			t.Fatalf("unexpected failure stage: %v", err)
		}
	}
}
