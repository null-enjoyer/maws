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

type protoEchoServer struct {
	srv  *httptest.Server
	addr string
}

func newProtoEchoServer() *protoEchoServer {
	srv := httptest.NewServer(http.HandlerFunc(protoEchoHandler))
	addr := strings.TrimPrefix(srv.URL, "http://")
	return &protoEchoServer{srv: srv, addr: addr}
}

func (e *protoEchoServer) Close() { e.srv.Close() }

const protoReadLimit = 64 << 20

func protoEchoHandler(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{OriginPatterns: []string{"*"}, Compression: true}
	c, err := u.Upgrade(w, r)
	if err != nil {
		return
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

	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, nc)
}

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

type protoSink struct {
	conn    net.Conn
	deflate bool
	compBuf []byte
	hdr     [frame.MaxHeaderSize]byte
}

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

func (s *protoSink) Control(op proto.Opcode, data []byte) error {
	if op == proto.Ping {
		return s.writeControl(frame.OpPong, data)
	}
	return nil
}

func (s *protoSink) writeControl(op frame.Opcode, data []byte) error {
	return s.writeFrame(frame.Header{FIN: true, Opcode: op, Length: int64(len(data))}, data)
}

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

func statusPayload(st proto.Status) []byte {
	return []byte{byte(uint16(st) >> 8), byte(uint16(st))}
}
