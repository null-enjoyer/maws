package ws

import (
	"bufio"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/null-enjoyer/maws/internal/httphead"
)

// Upgrader holds the server handshake policy. Its zero value is usable: it
// upgrades same-origin requests, negotiates no subprotocol, applies the default
// 32 MiB message limit, and uses 4096-byte I/O buffers. It is safe to use one
// Upgrader concurrently across many requests.
type Upgrader struct {
	// Subprotocols lists the server's supported subprotocols in preference
	// order. The first one the client also offers is negotiated; if none match,
	// no subprotocol is negotiated. nil negotiates nothing.
	Subprotocols []string

	// OriginPatterns controls cross-origin acceptance. nil (the default) allows
	// only same-origin requests (the Origin header absent, or its host equal to
	// the request Host). Otherwise the Origin host must match one pattern; a
	// pattern of "*" allows all origins, and patterns may use "*" wildcards
	// (e.g. "*.example.com").
	//
	// This is a browser-CSRF control ONLY, not an access-control / authentication
	// mechanism. A request with NO Origin header is always allowed, because only
	// browsers send Origin: a non-browser client (curl, a Go client, an attacker's
	// server) simply omits it and is never restricted by this check. Use real
	// authentication (tokens, cookies validated server-side) to gate access; use
	// OriginPatterns only to stop a browser on another site from opening a socket
	// to you on a logged-in user's behalf. A malformed pattern silently matches
	// nothing.
	OriginPatterns []string

	// Compression enables permessage-deflate negotiation (RFC 7692). When set and
	// the client offers a valid permessage-deflate extension, the server accepts
	// it with no context takeover in either direction (declining any reduced
	// server_max_window_bits, which the deflate codec cannot emit). Inbound
	// compressed messages are decompressed transparently and outbound text/binary
	// messages are compressed; an empty message is sent uncompressed.
	Compression bool

	// FlateFactory selects the permessage-deflate engine used once Compression is
	// negotiated. nil (the default) uses the in-tree, dependency-free stdlib
	// compress/flate engine. Supply a factory for a faster engine — e.g.
	// klauspost.Factory{} from github.com/null-enjoyer/maws/compress/klauspost.
	// The factory chooses only the engine that produces raw DEFLATE bytes; it has
	// no effect on negotiation or safety, so Compression's behavior is unchanged.
	FlateFactory FlateFactory

	// MaxMessageSize caps inbound messages (and is the zip-bomb cap). A
	// message exceeding it fails with close 1009. 0 selects the 32 MiB default.
	MaxMessageSize int64

	// ReadBufferSize and WriteBufferSize are the I/O buffer sizes in bytes; they
	// do not limit message size. 0 selects 4096. The read buffer reuses the
	// buffer net/http hijacks when ReadBufferSize is 0.
	ReadBufferSize  int
	WriteBufferSize int
}

// HandshakeError describes why an upgrade request was rejected. Upgrade has
// already written the corresponding HTTP error response when it returns one.
type HandshakeError struct{ Reason string }

// Error returns the rejection reason, prefixed with "ws: ".
func (e *HandshakeError) Error() string { return "ws: " + e.Reason }

// rejectErr writes an HTTP error response and returns the matching
// HandshakeError in handshake's 5-value form (raw conn, reader, subprotocol,
// compression, error).
func rejectErr(w http.ResponseWriter, status int, reason string) (net.Conn, *bufio.Reader, string, bool, error) {
	http.Error(w, http.StatusText(status), status)
	return nil, nil, "", false, &HandshakeError{Reason: reason}
}

// Upgrade performs the RFC 6455 §4.2 server handshake: it validates the request,
// checks the origin, negotiates a subprotocol, writes the 101 response, hijacks
// the connection, and returns a *Conn ready for reads and writes. On failure it
// writes an HTTP error response and returns a *HandshakeError.
//
// The hijacked bufio.Reader is reused as the connection's read buffer so any
// bytes a client pipelined immediately after the handshake are not lost.
//
// It is a thin wrapper over handshake (shared with the epoll Engine): handshake
// validates, negotiates, hijacks, and writes the 101; Upgrade then applies the
// ReadBufferSize policy and constructs the blocking *Conn.
func (u *Upgrader) Upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	netConn, br, subprotocol, compressed, err := u.handshake(w, r)
	if err != nil {
		return nil, err
	}

	// Reuse the hijacked reader so any pipelined post-handshake bytes (already
	// buffered by net/http) reach the read side. When a custom ReadBufferSize is
	// requested, carry those buffered bytes into a new reader via prefixConn.
	connForWS := netConn
	if u.ReadBufferSize > 0 {
		if n := br.Buffered(); n > 0 {
			buffered, _ := br.Peek(n) // cannot fail for n == Buffered()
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

// handshake runs the RFC 6455 §4.2 server handshake up to and including the 101
// response: it validates the request, checks the origin, negotiates a
// subprotocol and permessage-deflate, hijacks the connection, and writes the 101.
// It does NOT construct a *Conn, so both the blocking Upgrade and the event-driven
// Engine drive the same handshake policy and then build their own connection
// wrapper over the returned raw transport.
//
// On success it returns the raw hijacked transport, the hijacked bufio.Reader
// (whose Buffered bytes are any frames the client pipelined past the handshake),
// the negotiated subprotocol, and whether permessage-deflate was accepted. On
// rejection it writes the HTTP error response and returns a *HandshakeError (or a
// transport error if the 101 write itself fails).
func (u *Upgrader) handshake(w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.Reader, string, bool, error) {
	// Validation order per RFC 6455 §4.2.1: method, Connection token, Upgrade
	// token, version, origin, key, hijackability.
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
		// Advertise the supported version on a mismatch (RFC 6455 §4.4).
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

	// permessage-deflate negotiation (RFC 7692). When Compression is set, accept the
	// first valid offer, forcing no-context-takeover both directions and declining any
	// reduced server_max_window_bits (the flate codec cannot emit a reduced compress
	// window — declining is conformant, RFC 7692 §7.1.2). A malformed header or no
	// acceptable offer leaves the connection uncompressed.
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

	// Write the 101 response directly to the transport (RFC 6455 §4.2.2). The
	// hijacked bufio.Writer is intentionally bypassed so its backing buffer stays
	// pristine for reuse and no flush ordering is involved.
	var resp []byte
	resp = append(resp, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "...)
	resp = append(resp, httphead.ComputeAcceptKey(challengeKey)...)
	resp = append(resp, "\r\n"...)
	if subprotocol != "" {
		resp = append(resp, "Sec-WebSocket-Protocol: "...)
		resp = append(resp, subprotocol...)
		resp = append(resp, "\r\n"...)
	}
	// The negotiated permessage-deflate response goes after Sec-WebSocket-Protocol
	// (RFC 7692 §5.1 / §9.1); empty when no extension was accepted.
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

// maxMessageSize resolves the configured inbound limit, applying the 32 MiB
// default when unset.
func (u *Upgrader) maxMessageSize() int64 {
	if u.MaxMessageSize > 0 {
		return u.MaxMessageSize
	}
	return defaultMaxMessageSize
}

// originAllowed implements the OriginPatterns policy. A request with no Origin
// header, or whose Origin host equals the request Host, is always allowed
// (same-origin). With OriginPatterns nil, only same-origin is allowed; otherwise
// the Origin host must match a pattern ("*" allows all; patterns may use "*"
// wildcards via path.Match).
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

// prefixConn is a net.Conn that first serves bytes the HTTP server buffered past
// the handshake request (a client that pipelined frames) before delegating to
// the real connection. Used only when a non-zero ReadBufferSize forces a new
// reader, so those bytes are not stranded in the hijacked reader.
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
