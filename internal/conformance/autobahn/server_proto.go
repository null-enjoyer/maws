package autobahn

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	ws "github.com/null-enjoyer/maws"
	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/proto"
)

// This file adds a SECOND in-process echo server that drives the PUSH-mode
// parser (internal/proto) instead of the blocking Conn read path, so the same
// Autobahn catalog can stress the parser end-to-end over real (chunked) TCP. It
// is a goroutine-per-conn driver — NOT the final epoll Engine — that exists only
// to subject the push parser to the partial-frame conditions (header or payload
// split across reads) the event loop will face: it reads raw bytes off the
// net.Conn, feeds them to parser.Parse, and echoes whatever the parser completes.

// protoEchoServer is the parser-backed counterpart of echoServer.
type protoEchoServer struct {
	srv  *httptest.Server
	addr string
}

// newProtoEchoServer starts the in-process parser-backed echo server.
func newProtoEchoServer() *protoEchoServer {
	srv := httptest.NewServer(http.HandlerFunc(protoEchoHandler))
	addr := strings.TrimPrefix(srv.URL, "http://")
	return &protoEchoServer{srv: srv, addr: addr}
}

// Close shuts the server down.
func (e *protoEchoServer) Close() { e.srv.Close() }

// protoReadLimit mirrors the blocking echo server's SetReadLimit(64 MiB).
const protoReadLimit = 64 << 20

// protoEchoHandler upgrades the request with ws.Upgrader, takes the raw transport
// via NetConn(), and runs the push-parser echo loop: read bytes -> parser.Parse
// -> on each completed Message echo it back (compressed when negotiated), on a
// ping reply with a pong, on a clean peer close echo the close, and on a parser
// protocol error send the carried close code. Compression is fed into the parser
// Config by re-deriving the negotiation result the Upgrader put on the wire.
func protoEchoHandler(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{OriginPatterns: []string{"*"}, Compression: true}
	c, err := u.Upgrade(w, r)
	if err != nil {
		return // Upgrade already wrote the HTTP error response.
	}
	defer c.CloseNow()
	nc := c.NetConn()

	deflate := protoNegotiatedCompression(r)
	parser := proto.NewParser(proto.Config{
		IsServer:  true,
		Deflate:   deflate,
		ReadLimit: protoReadLimit,
	})
	sink := &protoSink{conn: nc, deflate: deflate}

	readBuf := make([]byte, 32<<10)
	for {
		n, rerr := nc.Read(readBuf)
		if n > 0 {
			if _, perr := parser.Parse(readBuf[:n], sink); perr != nil {
				handleParseErr(sink, perr)
				break
			}
		}
		if rerr != nil {
			break
		}
	}

	// Drain queued client bytes so our Close is delivered over a clean FIN rather
	// than racing an RST (mirrors echoHandler's transport-teardown nicety).
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, nc)
}

// handleParseErr completes the connection teardown for a terminal Parse error: a
// clean peer close is echoed with the peer's code (CloseError.EchoPayload), a
// self-detected protocol violation is failed with its carried status, and a sink
// write error (the echo/pong itself failed) just tears down.
func handleParseErr(s *protoSink, err error) {
	var ce *proto.CloseError
	var pe *proto.ProtocolError
	switch {
	case errors.As(err, &ce):
		_ = s.writeControl(frame.OpClose, ce.EchoPayload())
	case errors.As(err, &pe):
		_ = s.writeControl(frame.OpClose, statusPayload(pe.Status))
	}
}

// protoNegotiatedCompression re-derives whether the Upgrader negotiated
// permessage-deflate for this request, using the SAME httphead policy as
// negotiateCompression in compress.go (force no-context-takeover both
// directions, decline a reduced server window). The result must match what
// Upgrade put on the wire, or the parser's RSV1 policy would disagree with the
// client's compressed frames.
func protoNegotiatedCompression(r *http.Request) bool {
	offers, err := httphead.ParseExtensions(r.Header.Values("Sec-WebSocket-Extensions"))
	if err != nil {
		return false
	}
	_, _, ok := httphead.NegotiateDeflate(offers, httphead.DeflateConfig{
		ServerNoContextTakeover:    true,
		ClientNoContextTakeover:    true,
		DeclineReducedServerWindow: true,
	})
	return ok
}

// protoSink echoes parser events back over the raw transport. The server never
// masks (RFC 6455 §5.1). All writes happen on the single read/parse goroutine,
// so they are serialized without a lock.
type protoSink struct {
	conn    net.Conn
	deflate bool
	compBuf []byte                    // reused compress-output scratch
	hdr     [frame.MaxHeaderSize]byte // reused frame-header scratch
}

// Message echoes a completed data message, compressing it (RSV1) when
// permessage-deflate was negotiated and the message is non-empty — mirroring the
// blocking server's shouldCompressData (an empty message is sent uncompressed).
func (s *protoSink) Message(typ proto.MessageType, data []byte) error {
	op := frame.OpText
	if typ == proto.Binary {
		op = frame.OpBinary
	}
	payload := data
	rsv1 := false
	if s.deflate && len(data) > 0 {
		comp, err := pmd.PoolFor(nil).Compress(s.compBuf[:0], data, 1)
		if err != nil {
			return err
		}
		s.compBuf = comp
		payload = comp
		rsv1 = true
	}
	return s.writeFrame(frame.Header{FIN: true, Opcode: op, RSV1: rsv1, Length: int64(len(payload))}, payload)
}

// Control replies to a ping with a pong echoing the payload; a pong is ignored.
func (s *protoSink) Control(op proto.Opcode, data []byte) error {
	if op == proto.Ping {
		return s.writeControl(frame.OpPong, data)
	}
	return nil // pong: ignored
}

// writeControl frames and sends one control frame (server unmasked).
func (s *protoSink) writeControl(op frame.Opcode, data []byte) error {
	return s.writeFrame(frame.Header{FIN: true, Opcode: op, Length: int64(len(data))}, data)
}

// writeFrame encodes h's header into the reused scratch and writes header then
// payload to the transport (two writes: the payload is written straight from the
// caller's slice with no extra copy).
func (s *protoSink) writeFrame(h frame.Header, payload []byte) error {
	n, err := frame.EncodeHeader(s.hdr[:], h)
	if err != nil {
		return err
	}
	if _, err := s.conn.Write(s.hdr[:n]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := s.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// statusPayload builds the 2-byte close payload for a self-detected failure
// status (1002/1007/1009; never the wire-illegal 1005).
func statusPayload(st proto.Status) []byte {
	return []byte{byte(uint16(st) >> 8), byte(uint16(st))}
}
