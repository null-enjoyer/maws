package maws

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/null-enjoyer/maws/internal/httphead"
)

type bufferedHijacker struct {
	*httptest.ResponseRecorder
	conn net.Conn
	rw   *bufio.ReadWriter
}

func (h *bufferedHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, h.rw, nil
}

type handshakeCaptureConn struct {
	nopConn
	wire   bytes.Buffer
	err    error
	closed bool
}

func (c *handshakeCaptureConn) Write(p []byte) (int, error) {
	if c.err != nil {
		return 0, c.err
	}
	return c.wire.Write(p)
}

func (c *handshakeCaptureConn) Close() error {
	c.closed = true
	return nil
}

func TestHandshakeHijackedBuffers(t *testing.T) {
	for _, tt := range []struct {
		name       string
		writerSize int
		protocol   string
		writeError bool
	}{
		{"buffered", 4096, "chat", false},
		{"small-writer", 16, "chat", false},
		{"long-protocol", 4096, strings.Repeat("a", 8192), false},
		{"nil-writer", 0, "chat", false},
		{"write-error", 4096, "chat", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			conn := &handshakeCaptureConn{}
			writeErr := errors.New("test transport write failed")
			if tt.writeError {
				conn.err = writeErr
			}
			reader := bufio.NewReader(strings.NewReader("early-frame"))
			if _, err := reader.Peek(11); err != nil {
				t.Fatal(err)
			}
			var unusedWriterBuffer []byte
			var writer *bufio.Writer
			if tt.writerSize != 0 {
				writer = bufio.NewWriterSize(conn, tt.writerSize)
				if _, err := writer.WriteString("pending"); err != nil {
					t.Fatal(err)
				}
			}
			if writer != nil {
				unusedWriterBuffer = writer.AvailableBuffer()
				unusedWriterBuffer = unusedWriterBuffer[:cap(unusedWriterBuffer)]
				for i := range unusedWriterBuffer {
					unusedWriterBuffer[i] = 0xa5
				}
			}
			hijacker := &bufferedHijacker{httptest.NewRecorder(), conn, &bufio.ReadWriter{Reader: reader, Writer: writer}}
			r := newUpgradeRequest(t)
			r.Header.Set("Sec-WebSocket-Protocol", tt.protocol)
			r.Header.Set("Sec-WebSocket-Extensions", `permessage-deflate; client_max_window_bits="15"`)
			u := &Upgrader{Subprotocols: []string{tt.protocol}, Compression: true}
			nc, br, protocol, compressed, err := u.handshake(hijacker, r)
			for i, value := range unusedWriterBuffer {
				if value != 0xa5 {
					t.Fatalf("handshake touched unused hijacked writer buffer at byte %d", i)
				}
			}
			if tt.writeError {
				if !errors.Is(err, writeErr) || !conn.closed || nc != nil {
					t.Fatalf("write failure: conn=%v closed=%v err=%v", nc, conn.closed, err)
				}
				return
			}
			if err != nil || nc != conn || br != reader || protocol != tt.protocol || !compressed {
				t.Fatalf("handshake: conn=%v reader=%v protocol=%q compressed=%v err=%v", nc, br, protocol, compressed, err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(conn.wire.Bytes())), r)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Sec-WebSocket-Protocol") != tt.protocol || resp.Header.Get("Sec-WebSocket-Accept") != httphead.ComputeAcceptKey(r.Header.Get("Sec-WebSocket-Key")) {
				t.Fatalf("unexpected response: %#v", resp)
			}
			if got, err := br.Peek(11); err != nil || string(got) != "early-frame" {
				t.Fatalf("buffered input: %q, %v", got, err)
			}
			if writer != nil {
				conn.wire.Reset()
				if err := writer.Flush(); err != nil || conn.wire.String() != "pending" {
					t.Fatalf("pending writer content changed: %q, %v", conn.wire.String(), err)
				}
			}
		})
	}
}
