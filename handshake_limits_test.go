package maws

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
)

type handshakeScriptConn struct {
	net.Conn
	response  func(string) string
	reader    *strings.Reader
	readChunk int
	readBytes int
	readCalls int
	readErr   error
	closed    bool
	deadline  time.Time
}

func (c *handshakeScriptConn) Write(p []byte) (int, error) {
	if c.reader == nil {
		req, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(p)))
		if err != nil {
			return 0, err
		}
		c.reader = strings.NewReader(c.response(req.Header.Get("Sec-WebSocket-Key")))
	}
	return len(p), nil
}

func (c *handshakeScriptConn) Read(p []byte) (int, error) {
	c.readCalls++
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readChunk > 0 && len(p) > c.readChunk {
		p = p[:c.readChunk]
	}
	n, err := c.reader.Read(p)
	c.readBytes += n
	return n, err
}

func (c *handshakeScriptConn) Close() error {
	c.closed = true
	return nil
}

func (c *handshakeScriptConn) SetDeadline(deadline time.Time) error {
	c.deadline = deadline
	return nil
}

func TestDialHandshakeLimits(t *testing.T) {
	tests := []struct {
		name     string
		response func(string) string
		limitErr error
	}{
		{"status-line", func(string) string {
			return "HTTP/1.1 101 " + strings.Repeat("x", maxResponseHeaderBytes)
		}, errResponseHeaderLimit},
		{"header-line", func(key string) string {
			return handshakeResponse(key, "X: "+strings.Repeat("x", maxResponseHeaderBytes)+"\r\n")
		}, errResponseHeaderLimit},
		{"aggregate-headers", func(key string) string {
			return handshakeResponse(key, strings.Repeat("X: "+strings.Repeat("x", 800)+"\r\n", 100))
		}, errResponseHeaderLimit},
		{"header-count", func(key string) string {
			return handshakeResponse(key, strings.Repeat("X: a\r\n", maxResponseHeaderFields-2))
		}, errResponseHeaderLimit},
		{"subprotocol-count", func(key string) string {
			return handshakeResponse(key, "Sec-WebSocket-Protocol: "+strings.Repeat("a,", httphead.MaxTokenListTokens+1)+"\r\n")
		}, httphead.ErrHeaderListLimit},
		{"subprotocol-bytes", func(key string) string {
			return handshakeResponse(key, "Sec-WebSocket-Protocol: "+strings.Repeat("a", httphead.MaxHeaderListBytes+1)+"\r\n")
		}, httphead.ErrHeaderListLimit},
		{"extension-count", func(key string) string {
			return handshakeResponse(key, "Sec-WebSocket-Extensions: "+strings.Repeat("a,", httphead.MaxExtensions+1)+"\r\n")
		}, httphead.ErrHeaderListLimit},
		{"extension-params", func(key string) string {
			return handshakeResponse(key, "Sec-WebSocket-Extensions: a"+strings.Repeat(";b", httphead.MaxExtensionParams+1)+"\r\n")
		}, httphead.ErrHeaderListLimit},
	}
	for _, tt := range tests {
		for _, owned := range []bool{false, true} {
			name := tt.name + "/caller-owned"
			if owned {
				name = tt.name + "/dialer-owned"
			}
			t.Run(name, func(t *testing.T) {
				nc := &handshakeScriptConn{response: tt.response}
				d := &Dialer{HandshakeTimeout: time.Minute, ReadBufferSize: 2 * maxResponseHeaderBytes}
				d.NetDial = func(context.Context, string, string) (net.Conn, error) { return nc, nil }
				var c *Conn
				var err error
				if owned {
					c, _, err = d.Dial(context.Background(), "ws://example.com/")
				} else {
					c, _, err = d.DialConn(context.Background(), nc, "ws://example.com/")
				}
				if c != nil || !errors.Is(err, ErrBadHandshake) || !errors.Is(err, tt.limitErr) {
					t.Fatalf("Dial = (%v, %v), want nil, ErrBadHandshake wrapping %v", c, err, tt.limitErr)
				}
				if nc.closed != owned {
					t.Fatalf("transport closed = %v, want %v", nc.closed, owned)
				}
				if !owned && !nc.deadline.IsZero() {
					t.Fatal("caller-owned transport retained the handshake deadline")
				}
				if nc.readBytes > maxResponseHeaderBytes {
					t.Fatalf("read %d bytes, header budget = %d", nc.readBytes, maxResponseHeaderBytes)
				}
				if nc.readCalls != 1 {
					t.Fatalf("read calls = %d, want one buffered transport read", nc.readCalls)
				}
			})
		}
	}
}

func TestDialHandshakeBoundaryPreservesFrames(t *testing.T) {
	payload := strings.Repeat("x", 2*maxResponseHeaderBytes)
	var header [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(header[:], frame.Header{FIN: true, Opcode: frame.OpText, Length: int64(len(payload))})
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{defaultReadBufferSize, 2 * maxResponseHeaderBytes} {
		for _, boundary := range []bool{false, true} {
			for _, ending := range []string{"\r\n", "\n", "mixed"} {
				t.Run(strconv.Itoa(size)+"/boundary="+strconv.FormatBool(boundary)+"/"+ending, func(t *testing.T) {
					nc := &handshakeScriptConn{response: func(key string) string {
						response := handshakeResponse(key, "X: \r\n")
						if ending == "mixed" {
							response = strings.Replace(response, "\r\n", "\n", 1)
						} else {
							response = strings.ReplaceAll(response, "\r\n", ending)
						}
						if boundary {
							response = strings.Replace(response, "X: ", "X: "+strings.Repeat("a", maxResponseHeaderBytes-len(response)), 1)
						}
						return response + string(header[:n]) + payload
					}}
					c, _, err := (&Dialer{ReadBufferSize: size}).DialConn(context.Background(), nc, "ws://example.com/")
					if err != nil {
						t.Fatal(err)
					}
					defer c.CloseNow()
					if boundary && nc.readBytes != maxResponseHeaderBytes {
						t.Fatalf("read %d handshake bytes, want exactly %d", nc.readBytes, maxResponseHeaderBytes)
					}
					typ, got, err := c.ReadMessage()
					if err != nil || typ != Text || string(got) != payload {
						t.Fatalf("frame type = %v, size = %d, error = %v", typ, len(got), err)
					}
				})
			}
		}
	}
}

func TestDialHandshakeLineEndingsAndFieldBoundary(t *testing.T) {
	for _, ending := range []string{"\r\n", "\n", "mixed"} {
		for _, chunk := range []int{0, 1} {
			t.Run(ending+"/"+strconv.Itoa(chunk), func(t *testing.T) {
				nc := &handshakeScriptConn{readChunk: chunk, response: func(key string) string {
					response := handshakeResponse(key, strings.Repeat("X: a\r\n\tb\r\n", maxResponseHeaderFields-3))
					if ending == "mixed" {
						response = strings.Replace(response, "\r\n", "\n", 1)
					} else {
						response = strings.ReplaceAll(response, "\r\n", ending)
					}
					return response + "\x81\x01x"
				}}
				c, resp, err := (&Dialer{}).DialConn(context.Background(), nc, "ws://example.com/")
				if err != nil {
					t.Fatal(err)
				}
				defer c.CloseNow()
				if values := resp.Header.Values("X"); len(values) != maxResponseHeaderFields-3 || values[0] != "a b" {
					t.Fatalf("folded headers = %q", values)
				}
				_, got, err := c.ReadMessage()
				if err != nil || string(got) != "x" {
					t.Fatalf("frame = %q, %v", got, err)
				}
			})
		}
	}
}

func TestDialConnFailedResponseBodyRemainsReadable(t *testing.T) {
	body := strings.Repeat("x", 2*maxResponseHeaderBytes)
	nc := &handshakeScriptConn{response: func(string) string {
		return "HTTP/1.1 403 Forbidden\r\nContent-Length: 131072\r\n\r\n" + body
	}}
	c, resp, err := (&Dialer{ReadBufferSize: 2 * maxResponseHeaderBytes}).DialConn(context.Background(), nc, "ws://example.com/")
	if c != nil || !errors.Is(err, ErrBadHandshake) || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("DialConn = (%v, %v, %v)", c, resp, err)
	}
	got, err := io.ReadAll(resp.Body)
	if err != nil || string(got) != body {
		t.Fatalf("response body size = %d, error = %v", len(got), err)
	}
	if nc.closed {
		t.Fatal("caller-owned transport was closed")
	}
}

func TestDialHandshakeReadErrorIdentity(t *testing.T) {
	want := errors.New("transport read failed")
	nc := &handshakeScriptConn{response: func(string) string { return "" }, readErr: want}
	_, _, err := (&Dialer{}).DialConn(context.Background(), nc, "ws://example.com/")
	if !errors.Is(err, want) || errors.Is(err, ErrBadHandshake) {
		t.Fatalf("error = %v, want transport error identity", err)
	}
}

func TestDialHandshakeLimitPreservesCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nc := &handshakeScriptConn{response: func(key string) string {
		cancel()
		return handshakeResponse(key, "X: "+strings.Repeat("x", maxResponseHeaderBytes)+"\r\n")
	}}
	_, _, err := (&Dialer{}).DialConn(ctx, nc, "ws://example.com/")
	if !errors.Is(err, context.Canceled) || nc.closed || !nc.deadline.IsZero() {
		t.Fatalf("error = %v, closed = %v, deadline = %v", err, nc.closed, nc.deadline)
	}
}

func TestDialHandshakeRawPeerByteAtATime(t *testing.T) {
	for _, excess := range []bool{false, true} {
		t.Run(strconv.FormatBool(excess), func(t *testing.T) {
			serverDone := make(chan struct{})
			url := rawServer(t, func(nc net.Conn) {
				defer close(serverDone)
				defer nc.Close()
				_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
				_, key := readClientGET(bufio.NewReader(nc))
				fields := maxResponseHeaderFields - 3
				if excess {
					fields++
				}
				response := handshakeResponse(key, strings.Repeat("X: a\n", fields)) + "\x81\x01x"
				for i := range response {
					if _, err := nc.Write([]byte{response[i]}); err != nil {
						return
					}
				}
			})
			c, _, err := (&Dialer{HandshakeTimeout: 5 * time.Second}).Dial(context.Background(), url)
			if excess {
				if c != nil || !errors.Is(err, errResponseHeaderLimit) || !errors.Is(err, ErrBadHandshake) {
					t.Fatalf("Dial = (%v, %v), want header limit failure", c, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer c.CloseNow()
				_, got, err := c.ReadMessage()
				if err != nil || string(got) != "x" {
					t.Fatalf("frame = %q, %v", got, err)
				}
			}
			<-serverDone
		})
	}
}

func TestUpgradeHandshakeListLimits(t *testing.T) {
	tests := []struct {
		name, header, value string
	}{
		{"protocol-count", "Sec-WebSocket-Protocol", strings.Repeat("a,", httphead.MaxTokenListTokens+1)},
		{"protocol-bytes", "Sec-WebSocket-Protocol", strings.Repeat("a", httphead.MaxHeaderListBytes+1)},
		{"extension-count", "Sec-WebSocket-Extensions", strings.Repeat("a,", httphead.MaxExtensions+1)},
		{"extension-params", "Sec-WebSocket-Extensions", "a" + strings.Repeat(";b", httphead.MaxExtensionParams+1)},
		{"extension-bytes", "Sec-WebSocket-Extensions", strings.Repeat("a", httphead.MaxHeaderListBytes+1)},
	}
	for _, tt := range tests {
		for _, enabled := range []bool{false, true} {
			name := tt.name + "/disabled"
			if enabled {
				name = tt.name + "/enabled"
			}
			t.Run(name, func(t *testing.T) {
				u := &Upgrader{Compression: enabled}
				if enabled {
					u.Subprotocols = []string{"a"}
				}
				r := newUpgradeRequest(t)
				r.Header.Set(tt.header, tt.value)
				rec := httptest.NewRecorder()
				c, err := u.Upgrade(rec, r)
				var handshakeErr *HandshakeError
				if c != nil || !errors.As(err, &handshakeErr) || rec.Code != http.StatusBadRequest {
					t.Fatalf("Upgrade = (%v, %v), HTTP %d, want rejection before hijack", c, err, rec.Code)
				}
			})
		}
	}
}

func TestUpgradeMalformedExtensionStillDeclines(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		r := newUpgradeRequest(t)
		r.Header.Set("Sec-WebSocket-Extensions", "permessage-deflate; =bad")
		rec := httptest.NewRecorder()
		_, err := (&Upgrader{Compression: enabled}).Upgrade(rec, r)
		if err == nil || rec.Code != http.StatusInternalServerError {
			t.Fatalf("HTTP %d, error = %v, want to reach the hijacker", rec.Code, err)
		}
	}
}
