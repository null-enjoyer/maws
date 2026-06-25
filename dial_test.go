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
