package maws

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pool"
)

// Upgrader promotes an HTTP request into a server-side WebSocket Conn by
// performing the RFC 6455 opening handshake. The zero value is usable, and all
// fields are optional, tuning subprotocol selection, origin checking,
// compression, and buffer sizing.
// Extension and subprotocol lists each allow 16 KiB of field values, with at
// most 128 subprotocols, 32 extensions, and 128 extension parameters in total.
type Upgrader struct {
	// Subprotocols lists the application subprotocols this server supports, in
	// order of preference. The first offered protocol that matches is selected
	// If nil, no subprotocol is negotiated
	Subprotocols []string

	// OriginPatterns lists allowed Origin host patterns (path.Match syntax, "*"
	// matches any). A same-origin request is always allowed. Cross-origin
	// requests are rejected unless they match a pattern, and if nil only
	// same-origin requests are permitted.
	OriginPatterns []string

	// Compression enables negotiation of the permessage-deflate extension when
	// the client offers it
	Compression bool

	// FlateFactory supplies the flate codec used for permessage-deflate. If nil,
	// the package default is used
	FlateFactory FlateFactory

	// MaxMessageSize is the maximum decoded inbound message size in bytes.
	// Values <= 0 select the default 32 MiB limit
	MaxMessageSize int64

	// MaxCompressedMessageSize bounds compressed inbound payload bytes before
	// inflation, excluding frame headers and control frames. Values <= 0 select
	// the default 64 MiB budget, independently of MaxMessageSize
	MaxCompressedMessageSize int64

	// ReadBufferSize sets the size of the connection read buffer in bytes. If
	// zero, the buffer from the hijacked connection is reused as-is
	ReadBufferSize int
	// WriteBufferSize sets the size of the connection write buffer in bytes. If
	// zero, defaultWriteBufferSize is used
	WriteBufferSize int
}

// HandshakeError reports that the WebSocket opening handshake was rejected. The
// HTTP error response has already been written to the client when this is
// returned
type HandshakeError struct{ Reason string }

// Error implements the error interface
func (e *HandshakeError) Error() string { return "ws: " + e.Reason }

// rejectErr writes an HTTP error response and returns a HandshakeError, using the
// handshake helper's multi-value signature so callers can return it directly
func rejectErr(w http.ResponseWriter, status int, reason string) (net.Conn, *bufio.Reader, string, bool, error) {
	http.Error(w, http.StatusText(status), status)
	return nil, nil, "", false, &HandshakeError{Reason: reason}
}

// Upgrade performs the server-side WebSocket handshake on r, hijacks the
// underlying connection, and returns an established Conn. On failure it writes
// an HTTP error response and returns a non-nil error (a *HandshakeError for
// protocol-level rejections)
func (u *Upgrader) Upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	netConn, br, subprotocol, compressed, err := u.handshake(w, r)
	if err != nil {
		return nil, err
	}

	connForWS := netConn
	if u.ReadBufferSize > 0 {
		// Preserve any bytes the old buffer read past the request (e.g. an early
		// client frame) so the new sized reader serves them before the socket
		if n := br.Buffered(); n > 0 {
			buffered, _ := br.Peek(n)
			connForWS = &prefixConn{Conn: netConn, prefix: append([]byte(nil), buffered...)}
		}
		br = bufio.NewReaderSize(connForWS, u.ReadBufferSize)
	}

	return newConn(connForWS, br, true, connOpts{
		subprotocol:              subprotocol,
		writeBufferSize:          u.WriteBufferSize,
		maxMessageSize:           u.maxMessageSize(),
		maxCompressedMessageSize: u.maxCompressedMessageSize(),
		compression:              compressed,
		flateFactory:             u.FlateFactory,
	}), nil
}

// handshake validates the upgrade request, negotiates the subprotocol and
// compression extension, hijacks the connection, and writes the 101 response. It
// returns the raw connection, its buffered reader, the selected subprotocol, and
// whether compression was negotiated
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
	// RFC 6455 4.2.1 requires the value to be exactly "13", not a comma list
	if versions := r.Header.Values("Sec-Websocket-Version"); len(versions) != 1 || strings.TrimSpace(versions[0]) != "13" {
		// RFC 6455 4.4: advertise the version we support so the client can retry
		w.Header().Set("Sec-WebSocket-Version", "13")
		return rejectErr(w, http.StatusBadRequest, "unsupported Sec-WebSocket-Version (need 13)")
	}
	allowed, err := u.originAllowed(r)
	if err != nil {
		return rejectErr(w, http.StatusInternalServerError, err.Error())
	}
	if !allowed {
		return rejectErr(w, http.StatusForbidden, "request origin not allowed")
	}
	challengeKey := r.Header.Get("Sec-Websocket-Key")
	if !httphead.IsValidKey(challengeKey) {
		return rejectErr(w, http.StatusBadRequest, "invalid or missing Sec-WebSocket-Key")
	}

	offered, err := httphead.ParseTokenList(r.Header.Values("Sec-Websocket-Protocol"))
	if err != nil {
		return rejectErr(w, http.StatusBadRequest, err.Error())
	}
	extensions, extensionErr := httphead.ParseExtensions(r.Header.Values("Sec-Websocket-Extensions"))
	if errors.Is(extensionErr, httphead.ErrHeaderListLimit) {
		return rejectErr(w, http.StatusBadRequest, extensionErr.Error())
	}
	subprotocol := ""
	if u.Subprotocols != nil {
		subprotocol = httphead.SelectSubprotocol(u.Subprotocols, offered)
	}

	compressionResponse := ""
	// Malformed extension offers decline compression negotiation
	if u.Compression && extensionErr == nil {
		if resp, ok := negotiateCompression(extensions); ok {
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

	// Use temporary scratch for the 101 response. The hijacked writer can
	// remain live for the connection lifetime.
	responseBuf := pool.Get(256)
	resp := (*responseBuf)[:0]
	resp = append(resp, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "...)
	resp = httphead.AppendAcceptKey(resp, challengeKey)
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
	_, err = netConn.Write(resp)
	pool.Put(responseBuf)
	if err != nil {
		_ = netConn.Close()
		return nil, nil, "", false, err
	}

	return netConn, brw.Reader, subprotocol, compressionResponse != "", nil
}

// maxMessageSize returns MaxMessageSize, or defaultMaxMessageSize when unset
func (u *Upgrader) maxMessageSize() int64 {
	if u.MaxMessageSize > 0 {
		return u.MaxMessageSize
	}
	return defaultMaxMessageSize
}

func (u *Upgrader) maxCompressedMessageSize() int64 {
	if u.MaxCompressedMessageSize > 0 {
		return u.MaxCompressedMessageSize
	}
	return defaultMaxCompressedMessageSize
}

// originAllowed reports whether the request's Origin is permitted. A missing
// Origin and same-origin requests are always allowed, otherwise the origin host
// must match one of OriginPatterns. A malformed pattern does not stop the other
// patterns from matching, and is surfaced as an error only when nothing matched
// so a misconfiguration is reported rather than silently denying every origin.
func (u *Upgrader) originAllowed(r *http.Request) (bool, error) {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true, nil
	}
	ou, err := url.Parse(origin)
	if err != nil {
		return false, nil
	}
	host := strings.ToLower(ou.Host)
	if strings.EqualFold(host, r.Host) {
		return true, nil
	}
	var badPattern error
	for _, pat := range u.OriginPatterns {
		if pat == "*" {
			return true, nil
		}
		ok, err := path.Match(strings.ToLower(pat), host)
		if err != nil {
			badPattern = fmt.Errorf("ws: malformed origin pattern %q: %w", pat, err)
			continue
		}
		if ok {
			return true, nil
		}
	}
	if badPattern != nil {
		return false, badPattern
	}
	return false, nil
}

// prefixConn serves a prerecorded byte prefix before reading from the underlying
// connection, preserving bytes buffered past the handshake when swapping readers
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
