package maws

import (
	"bufio"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/null-enjoyer/maws/internal/httphead"
)

type Upgrader struct {
	Subprotocols []string

	OriginPatterns []string

	Compression bool

	FlateFactory FlateFactory

	MaxMessageSize int64

	ReadBufferSize  int
	WriteBufferSize int
}

type HandshakeError struct{ Reason string }

func (e *HandshakeError) Error() string { return "ws: " + e.Reason }

func rejectErr(w http.ResponseWriter, status int, reason string) (net.Conn, *bufio.Reader, string, bool, error) {
	http.Error(w, http.StatusText(status), status)
	return nil, nil, "", false, &HandshakeError{Reason: reason}
}

func (u *Upgrader) Upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	netConn, br, subprotocol, compressed, err := u.handshake(w, r)
	if err != nil {
		return nil, err
	}

	connForWS := netConn
	if u.ReadBufferSize > 0 {
		if n := br.Buffered(); n > 0 {
			buffered, _ := br.Peek(n)
			connForWS = &prefixConn{Conn: netConn, prefix: append([]byte(nil), buffered...)}
		}
		br = bufio.NewReaderSize(connForWS, u.ReadBufferSize)
	}

	return newConn(connForWS, br, true, connOpts{
		subprotocol:     subprotocol,
		writeBufferSize: u.WriteBufferSize,
		maxMessageSize:  u.maxMessageSize(),
		compression:     compressed,
		flateFactory:    u.FlateFactory,
	}), nil
}

func (u *Upgrader) handshake(w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.Reader, string, bool, error) {
	if r.Method != http.MethodGet {
		return rejectErr(w, http.StatusMethodNotAllowed, "request method is not GET")
	}
	if !httphead.TokenListContains(r.Header["Connection"], "upgrade") {
		return rejectErr(w, http.StatusBadRequest, "'Connection' header missing 'upgrade' token")
	}
	if !httphead.TokenListContains(r.Header["Upgrade"], "websocket") {
		return rejectErr(w, http.StatusBadRequest, "'Upgrade' header missing 'websocket' token")
	}
	if !httphead.TokenListContains(r.Header["Sec-Websocket-Version"], "13") {
		w.Header().Set("Sec-WebSocket-Version", "13")
		return rejectErr(w, http.StatusBadRequest, "unsupported Sec-WebSocket-Version (need 13)")
	}
	if !u.originAllowed(r) {
		return rejectErr(w, http.StatusForbidden, "request origin not allowed")
	}
	challengeKey := r.Header.Get("Sec-Websocket-Key")
	if !httphead.IsValidKey(challengeKey) {
		return rejectErr(w, http.StatusBadRequest, "invalid or missing Sec-WebSocket-Key")
	}

	subprotocol := ""
	if u.Subprotocols != nil {
		offered := httphead.ParseTokenList([]string{r.Header.Get("Sec-Websocket-Protocol")})
		subprotocol = httphead.SelectSubprotocol(u.Subprotocols, offered)
	}

	compressionResponse := ""
	if u.Compression {
		if resp, ok := negotiateCompression(r.Header.Values("Sec-WebSocket-Extensions")); ok {
			compressionResponse = resp
		}
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		return rejectErr(w, http.StatusInternalServerError, "response does not support hijacking")
	}
	netConn, brw, err := hj.Hijack()
	if err != nil {
		return rejectErr(w, http.StatusInternalServerError, err.Error())
	}

	var resp []byte
	resp = append(resp, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "...)
	resp = append(resp, httphead.ComputeAcceptKey(challengeKey)...)
	resp = append(resp, "\r\n"...)
	if subprotocol != "" {
		resp = append(resp, "Sec-WebSocket-Protocol: "...)
		resp = append(resp, subprotocol...)
		resp = append(resp, "\r\n"...)
	}
	if compressionResponse != "" {
		resp = append(resp, "Sec-WebSocket-Extensions: "...)
		resp = append(resp, compressionResponse...)
		resp = append(resp, "\r\n"...)
	}
	resp = append(resp, "\r\n"...)
	if _, err := netConn.Write(resp); err != nil {
		_ = netConn.Close()
		return nil, nil, "", false, err
	}

	return netConn, brw.Reader, subprotocol, compressionResponse != "", nil
}

func (u *Upgrader) maxMessageSize() int64 {
	if u.MaxMessageSize > 0 {
		return u.MaxMessageSize
	}
	return defaultMaxMessageSize
}

func (u *Upgrader) originAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	ou, err := url.Parse(origin)
	if err != nil {
		return false
	}
	host := strings.ToLower(ou.Host)
	if strings.EqualFold(host, r.Host) {
		return true
	}
	if u.OriginPatterns == nil {
		return false
	}
	for _, pat := range u.OriginPatterns {
		if pat == "*" {
			return true
		}
		if ok, _ := path.Match(strings.ToLower(pat), host); ok {
			return true
		}
	}
	return false
}

type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}
