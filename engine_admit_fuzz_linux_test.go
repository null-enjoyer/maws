//go:build linux

package maws

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
)

// oracleConn feeds the reference handshake from a byte slice in chunks.
// Exhausted input without EOF behaves like an expired deadline.
type oracleConn struct {
	handshakeBuffer
	data     []byte
	chunk    int
	eof      bool
	timedOut bool
}

func (c *oracleConn) Read(p []byte) (int, error) {
	if len(c.data) == 0 {
		if c.eof {
			return 0, io.EOF
		}
		c.timedOut = true
		return 0, os.ErrDeadlineExceeded
	}
	n := min(len(p), c.chunk, len(c.data))
	copy(p, c.data[:n])
	c.data = c.data[n:]
	return n, nil
}

func (c *oracleConn) Write(p []byte) (int, error) {
	if c.timedOut {
		return 0, os.ErrDeadlineExceeded
	}
	return c.handshakeBuffer.Write(p)
}

type handshakeOutcome struct {
	response    []byte
	upgraded    bool
	subprotocol string
	compressed  bool
	stream      []byte // bytes after the request header, buffered or unread
	limitClause bool   // reference only: 431 from an exhausted limit after a parse error
}

// referenceHandshake is the goroutine handshake of Engine.Serve before
// loop-side admission, with registration replaced by capture
func referenceHandshake(e *Engine, data []byte, limit int64, eof bool) handshakeOutcome {
	c := &oracleConn{data: data, chunk: 4096, eof: eof}
	limited := &io.LimitedReader{R: c, N: limit + 1}
	br := bufio.NewReaderSize(limited, 4096)
	w := &engineHandshakeResponse{conn: c, reader: br}
	out := func() handshakeOutcome { return handshakeOutcome{response: c.b} }
	r, err := http.ReadRequest(br)
	consumed := limit + 1 - limited.N - int64(br.Buffered())
	if consumed > limit || (err != nil && limited.N == 0) {
		http.Error(w, "request headers too large", http.StatusRequestHeaderFieldsTooLarge)
		o := out()
		o.limitClause = err != nil && consumed <= limit
		return o
	}
	if err != nil {
		http.Error(w, "invalid HTTP request", http.StatusBadRequest)
		return out()
	}
	if r.ProtoMajor != 1 || r.ProtoMinor != 1 || !strings.HasPrefix(r.RequestURI, "/") || r.URL.IsAbs() || r.ContentLength != 0 || len(r.TransferEncoding) != 0 || !validEngineRequestHeaders(r) {
		http.Error(w, "expected bodyless HTTP/1.1 request", http.StatusBadRequest)
		return out()
	}
	if len(r.Header.Values("Expect")) != 0 {
		http.Error(w, "expectations are unsupported", http.StatusExpectationFailed)
		return out()
	}
	_, reader, subprotocol, compressed, err := e.upgrader.handshake(w, r)
	if err != nil {
		return out()
	}
	buffered, _ := reader.Peek(reader.Buffered())
	o := out()
	o.upgraded, o.subprotocol, o.compressed = true, subprotocol, compressed
	o.stream = append(append([]byte(nil), buffered...), c.data...)
	return o
}

// loopHandshake runs the loop-side parser over data delivered in reads of the
// given sizes, following readHandshake's buffering
func loopHandshake(e *Engine, data []byte, reads []int, limit int, eof bool) (handshakeOutcome, bool) {
	var scan handshakeScan
	var got []byte
	pos := 0
	ri := 0
	for {
		if pos == len(data) {
			if !eof {
				return handshakeOutcome{}, false // deadline: closed without response
			}
			v, req, consumed := scan.advance(got, limit, true)
			return loopAnswer(e, v, req, got, consumed, nil), true
		}
		k := len(data) - pos
		if ri < len(reads) && reads[ri] > 0 {
			k = min(k, reads[ri])
		}
		ri++
		if got != nil {
			k = min(k, limit+1-len(got))
		}
		got = append(got, data[pos:pos+k]...)
		pos += k
		if v, req, consumed := scan.advance(got, limit, false); v != handshakeMore {
			return loopAnswer(e, v, req, got, consumed, data[pos:]), true
		}
	}
}

func loopAnswer(e *Engine, v handshakeVerdict, req *http.Request, got []byte, consumed int, rest []byte) handshakeOutcome {
	out := &handshakeBuffer{}
	w := &engineHandshakeResponse{conn: out}
	switch v {
	case handshakeTooLarge:
		rejectHeadersTooLarge(w)
	case handshakeInvalid:
		rejectInvalidRequest(w)
	case handshakeRequest:
		_, _, subprotocol, compressed, err := e.answerHandshake(w, req)
		if err == nil {
			return handshakeOutcome{response: out.b, upgraded: true, subprotocol: subprotocol, compressed: compressed,
				stream: append(append([]byte(nil), got[consumed:]...), rest...)}
		}
	}
	return handshakeOutcome{response: out.b}
}

func statusOf(resp []byte) string {
	line, _, _ := bytes.Cut(resp, []byte("\r\n"))
	return string(line)
}

func checkHandshakeEquivalence(t *testing.T, data []byte, splits []byte, eof bool, cfg byte) {
	const limit = 512
	up := Upgrader{}
	if cfg&1 != 0 {
		up.Subprotocols = []string{"chat", "v2"}
	}
	if cfg&2 != 0 {
		up.Compression = true
	}
	if cfg&4 != 0 {
		up.OriginPatterns = []string{"*.example.com"}
	}
	e := &Engine{upgrader: up}
	reads := make([]int, len(splits))
	for i, b := range splits {
		reads[i] = int(b)
	}
	ref := referenceHandshake(e, data, limit, eof)
	got, answered := loopHandshake(e, data, reads, limit, eof)
	is400 := func(resp []byte) bool { return strings.HasPrefix(statusOf(resp), "HTTP/1.1 400 ") }
	if !answered {
		// A request that never completes closes at its deadline. The reference
		// may have answered 400 earlier, and the loop must reach the same 400
		// once the input ends.
		if len(ref.response) != 0 {
			atEOF, _ := loopHandshake(e, data, reads, limit, true)
			if !is400(ref.response) || !is400(atEOF.response) {
				t.Fatalf("loop closed silently, reference answered %q", ref.response)
			}
		}
		return
	}
	if !eof && len(ref.response) == 0 && is400(got.response) {
		// The loop rejected a malformed complete line before the reference
		// read the next byte. The reference must reject it once the input ends.
		if atEOF := referenceHandshake(e, data, limit, true); !is400(atEOF.response) {
			t.Fatalf("loop answered %q early, reference at EOF %q", got.response, atEOF.response)
		}
		return
	}
	if ref.limitClause && is400(got.response) {
		// Deterministic rule: a parse error within the limit is 400
		return
	}
	if !bytes.Equal(got.response, ref.response) || got.upgraded != ref.upgraded || got.subprotocol != ref.subprotocol || got.compressed != ref.compressed {
		t.Fatalf("response differs\nloop: %q %v %q %v\nref:  %q %v %q %v", got.response, got.upgraded, got.subprotocol, got.compressed, ref.response, ref.upgraded, ref.subprotocol, ref.compressed)
	}
	if got.upgraded && !bytes.Equal(got.stream, ref.stream) {
		t.Fatalf("pipelined bytes differ\nloop: %q\nref:  %q", got.stream, ref.stream)
	}
}

func handshakeEquivalenceSeeds() []string {
	valid := "GET /chat HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
	return []string{
		valid + "\r\n",
		valid + "\r\n\x82\x84abcd1234",
		valid + "Sec-WebSocket-Protocol: v2, chat\r\nSec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n\r\n",
		valid + "Origin: http://a.example.com\r\n\r\n",
		valid + "Origin: http://evil.invalid\r\n\r\n",
		strings.Replace(valid, "GET", "POST", 1) + "\r\n",
		strings.Replace(valid, "HTTP/1.1", "HTTP/1.0", 1) + "\r\n",
		valid + "Expect: 100-continue\r\n\r\n",
		valid + "Content-Length: 3\r\n\r\nabc",
		valid + "X-Pad: " + strings.Repeat("x", 400) + "\r\n\r\n",
		valid + "X-Pad: " + strings.Repeat("x", 600) + "\r\n\r\n",
		valid + "Bad Line\r\n" + strings.Repeat("y", 700),
		valid + " folded\r\n\r\n",
		valid + "X-A: 1\r\n continued\r\n\r\n",
		strings.ReplaceAll(valid, "\r\n", "\n") + "\n",
		"\r\n" + valid + "\r\n",
		"GARBAGE\r\n",
		"GET / HTTP/1.1\r\nHost: h\r\n",
		strings.Repeat("z", 700),
		"",
	}
}

func FuzzEngineHandshakeEquivalence(f *testing.F) {
	for i, s := range handshakeEquivalenceSeeds() {
		f.Add([]byte(s), []byte{}, true, byte(i))
		f.Add([]byte(s), []byte{1, 7, 30, 3}, false, byte(i+3))
	}
	f.Fuzz(func(t *testing.T, data, splits []byte, eof bool, cfg byte) {
		if len(data) > 4096 || len(splits) > 64 {
			return
		}
		checkHandshakeEquivalence(t, data, splits, eof, cfg)
	})
}

func TestEngineHandshakeEquivalenceSplits(t *testing.T) {
	for _, s := range handshakeEquivalenceSeeds() {
		for _, eof := range []bool{false, true} {
			for _, step := range []byte{1, 2, 5, 13, 64, 200} {
				splits := bytes.Repeat([]byte{step}, 64)
				for cfg := byte(0); cfg < 8; cfg++ {
					checkHandshakeEquivalence(t, []byte(s), splits, eof, cfg)
				}
			}
		}
	}
}

var _ net.Conn = (*oracleConn)(nil)
