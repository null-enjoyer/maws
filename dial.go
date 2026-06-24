package ws

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/null-enjoyer/maws/internal/httphead"
)

// Dialer holds the client handshake policy — the mirror of Upgrader for the
// dialing side. Its zero value is usable (DefaultDialer): it negotiates no
// subprotocol, no compression, applies the default 32 MiB inbound message limit,
// uses 4096-byte I/O buffers, dials with a plain net.Dialer, and imposes no
// handshake timeout beyond the caller's context. A Dialer is safe to reuse across
// many concurrent Dial calls; it holds no per-connection state.
type Dialer struct {
	// Subprotocols lists the subprotocols to offer in Sec-WebSocket-Protocol, in
	// preference order. The server may select at most one; Dial rejects a
	// response naming a subprotocol that is not in this list (an unsolicited or
	// mismatched selection). nil offers none.
	Subprotocols []string

	// Compression, when true, offers permessage-deflate (RFC 7692) with no
	// context takeover in either direction. The connection compresses only if the
	// server's RESPONSE accepts a valid permessage-deflate element (decided by
	// applyDeflateResponse, never by the offer). When false, no extension is
	// offered and a server that returns one anyway fails the handshake.
	Compression bool

	// FlateFactory selects the permessage-deflate engine used once Compression is
	// negotiated. nil (the default) uses the in-tree, dependency-free stdlib
	// compress/flate engine. Supply a factory for a faster engine — e.g.
	// klauspost.Factory{} from github.com/null-enjoyer/maws/compress/klauspost.
	// The factory chooses only the engine that produces raw DEFLATE bytes; it has
	// no effect on negotiation or safety, so Compression's behavior is unchanged.
	FlateFactory FlateFactory

	// MaxMessageSize caps inbound messages (and is the zip-bomb cap). A message
	// exceeding it fails the connection with close 1009. 0 selects the 32 MiB
	// default. It can be overridden per-connection with Conn.SetReadLimit.
	MaxMessageSize int64

	// ReadBufferSize and WriteBufferSize are the I/O buffer sizes in bytes; they
	// do not limit message size. 0 selects 4096. The read buffer used for the
	// handshake response is reused for the live connection so any frames the
	// server pipelined immediately after the 101 are not lost.
	ReadBufferSize  int
	WriteBufferSize int

	// TLSConfig is the configuration for "wss" connections. It is cloned before
	// use; ServerName is defaulted to the dialed host (for SNI and certificate
	// verification) when left empty. nil uses a default TLS configuration. It is
	// ignored for plaintext "ws".
	TLSConfig *tls.Config

	// NetDial, when non-nil, establishes the underlying TCP connection (for proxy
	// or custom-resolver setups). It receives the dial context so it observes the
	// handshake deadline. When nil a net.Dialer is used. For "wss" the returned
	// connection is wrapped in TLS by Dial; NetDial itself returns the plaintext
	// transport.
	NetDial func(ctx context.Context, network, addr string) (net.Conn, error)

	// HandshakeTimeout bounds the whole handshake (dial, request write, response
	// read) ONLY when the Dial context carries no deadline of its own; a context
	// deadline always wins. 0 means no Dialer-imposed timeout.
	HandshakeTimeout time.Duration

	// Header carries extra request headers (Origin, Authorization, Cookie, …).
	// The mandatory handshake headers (Host, Upgrade, Connection,
	// Sec-WebSocket-{Version,Key,Protocol,Extensions}) are always set by Dial and
	// cannot be overridden through this field.
	Header http.Header
}

// DefaultDialer is the zero-value Dialer used by the package-level Dial.
var DefaultDialer = &Dialer{}

// ErrBadHandshake is returned (wrapped, with a detail message) when the server's
// handshake response is not a valid RFC 6455 §4.1 acceptance — a non-101 status,
// a missing or malformed upgrade header, a wrong Sec-WebSocket-Accept, an
// unsolicited subprotocol or extension, and similar. The *http.Response is still
// returned alongside the error so the caller can inspect status and headers
// (e.g. a redirect or auth challenge, which v1 does NOT follow). Test with
// errors.Is(err, ErrBadHandshake).
var ErrBadHandshake = errors.New("ws: bad handshake")

// mandatoryRequestHeaders are the handshake headers Dial owns; entries in
// Dialer.Header under these (canonical) keys are ignored so a caller cannot
// corrupt the upgrade. Keys are http.CanonicalHeaderKey form.
var mandatoryRequestHeaders = map[string]struct{}{
	"Host":                     {},
	"Upgrade":                  {},
	"Connection":               {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Protocol":   {},
	"Sec-Websocket-Extensions": {},
}

// Dial opens a WebSocket connection to urlStr over DefaultDialer. See
// Dialer.Dial.
func Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	return DefaultDialer.Dial(ctx, urlStr)
}

// Dial performs the RFC 6455 §4.1 client handshake to urlStr and returns a *Conn
// ready for reads and writes. urlStr must use the "ws" (plaintext) or "wss"
// (TLS) scheme; any other scheme is an error.
//
// On a successful 101 upgrade it returns the connection, the *http.Response (its
// body already drained), and a nil error. On a handshake failure it returns a
// nil Conn, the *http.Response when one was read (for inspection — v1 does NOT
// follow 3xx redirects or auth challenges), and an error wrapping ErrBadHandshake
// or the underlying transport/TLS error; the transport is closed in that case.
//
// Timeouts: a deadline on ctx always bounds the handshake. Dialer.HandshakeTimeout
// applies only when ctx carries no deadline. The deadline covers the dial,
// request write, and response read, and is cleared from the transport before the
// live Conn is returned, so it never bleeds into application I/O.
//
// The returned Conn is a CLIENT connection: every frame it writes is masked
// (RFC 6455 §5.3) and it requires the server's frames to be unmasked, rejecting a
// masked server frame with close 1002.
func (d *Dialer) Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	addr, hostname, hostHeader, requestURI, secure, err := d.parseDialURL(urlStr)
	if err != nil {
		return nil, nil, err
	}

	// Resolve the effective deadline: a ctx deadline wins; otherwise apply
	// HandshakeTimeout by deriving one. The derived context also bounds the dial
	// and TLS handshake (both honor ctx).
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && d.HandshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.HandshakeTimeout)
		defer cancel()
	}
	deadline, hasDeadline := ctx.Deadline()

	transport, err := d.dialTransport(ctx, addr, hostname, secure)
	if err != nil {
		return nil, nil, err
	}

	return d.handshakeOver(transport, requestURI, hostHeader, deadline, hasDeadline)
}

// DialConn performs the RFC 6455 §4.1 client handshake over an already-established
// transport nc that the CALLER owns: no TCP dial or TLS wrap is done, so for a
// "wss" urlStr the caller must pass an already-TLS-wrapped connection. urlStr
// supplies the Host header and request-URI and its scheme is validated. This is
// the entry point behind compatibility shims that expose a "dial over an existing
// net.Conn" API (e.g. gorilla's NewClient, gws's NewClientFromConn). On any
// handshake failure nc is closed and the *http.Response (when read) is returned.
func (d *Dialer) DialConn(ctx context.Context, nc net.Conn, urlStr string) (*Conn, *http.Response, error) {
	_, _, hostHeader, requestURI, _, err := d.parseDialURL(urlStr)
	if err != nil {
		return nil, nil, err
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && d.HandshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.HandshakeTimeout)
		defer cancel()
	}
	deadline, hasDeadline := ctx.Deadline()
	return d.handshakeOver(nc, requestURI, hostHeader, deadline, hasDeadline)
}

// parseDialURL validates urlStr's scheme and derives the dial address, the TLS
// SNI hostname, the Host header (omitting a scheme-default port per RFC 7230
// §5.4), and the origin-form request-URI (RFC 7230 §5.3.1, defaulting to "/").
func (d *Dialer) parseDialURL(urlStr string) (addr, hostname, hostHeader, requestURI string, secure bool, err error) {
	u, err := url.Parse(urlStr)
	if err != nil {
		return "", "", "", "", false, fmt.Errorf("ws: invalid url: %w", err)
	}
	var defaultPort string
	switch u.Scheme {
	case "ws":
		secure, defaultPort = false, "80"
	case "wss":
		secure, defaultPort = true, "443"
	default:
		return "", "", "", "", false, fmt.Errorf("ws: unsupported URL scheme %q (want ws or wss)", u.Scheme)
	}
	hostname = u.Hostname()
	port := u.Port()
	if port == "" {
		port = defaultPort
	}
	addr = net.JoinHostPort(hostname, port)
	hostHeader = hostname
	if port != defaultPort {
		hostHeader = net.JoinHostPort(hostname, port)
	}
	requestURI = u.EscapedPath()
	if requestURI == "" {
		requestURI = "/"
	}
	if u.RawQuery != "" {
		requestURI += "?" + u.RawQuery
	}
	return addr, hostname, hostHeader, requestURI, secure, nil
}

// handshakeOver performs the client handshake — request write, response read, and
// RFC 6455 §4.1 validation — over an already-established transport, returning the
// live client *Conn on success. The transport is closed on any failure. deadline
// (when hasDeadline) bounds the write and read and is cleared from the transport
// before the live Conn is returned, so it never bleeds into application I/O.
func (d *Dialer) handshakeOver(transport net.Conn, requestURI, hostHeader string, deadline time.Time, hasDeadline bool) (*Conn, *http.Response, error) {
	if hasDeadline {
		_ = transport.SetDeadline(deadline)
	}

	key, err := httphead.GenerateKey()
	if err != nil {
		_ = transport.Close()
		return nil, nil, fmt.Errorf("ws: cannot generate Sec-WebSocket-Key: %w", err)
	}

	if _, err := transport.Write(d.buildRequest(requestURI, hostHeader, key)); err != nil {
		_ = transport.Close()
		return nil, nil, fmt.Errorf("ws: write handshake request: %w", err)
	}

	// Keep THIS bufio.Reader for the live Conn: http.ReadResponse may buffer
	// frames the server pipelined right after the 101, and they must reach the
	// read side.
	readBufSize := d.ReadBufferSize
	if readBufSize <= 0 {
		readBufSize = defaultWriteBufferSize // 4096, shared I/O default
	}
	br := bufio.NewReaderSize(transport, readBufSize)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = transport.Close()
		return nil, nil, fmt.Errorf("ws: read handshake response: %w", err)
	}

	c, err := d.finishHandshake(transport, br, resp, key)
	if err != nil {
		_ = transport.Close()
		return nil, resp, err
	}

	// Clear the handshake deadline so it never bounds application I/O.
	if hasDeadline {
		_ = transport.SetDeadline(time.Time{})
	}
	return c, resp, nil
}

// dialTransport establishes the underlying transport for addr: a TCP connection
// via Dialer.NetDial (or a context-aware net.Dialer), wrapped in TLS for "wss"
// with ServerName defaulted to hostname (SNI + verification). It returns the
// transport ready for the handshake bytes.
func (d *Dialer) dialTransport(ctx context.Context, addr, hostname string, secure bool) (net.Conn, error) {
	var (
		nc  net.Conn
		err error
	)
	if d.NetDial != nil {
		nc, err = d.NetDial(ctx, "tcp", addr)
	} else {
		var nd net.Dialer
		nc, err = nd.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("ws: dial %s: %w", addr, err)
	}
	if !secure {
		return nc, nil
	}

	cfg := d.TLSConfig
	if cfg == nil {
		cfg = &tls.Config{}
	} else {
		cfg = cfg.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = hostname
	}
	tlsConn := tls.Client(nc, cfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("ws: TLS handshake: %w", err)
	}
	return tlsConn, nil
}

// buildRequest assembles the GET upgrade request bytes (RFC 6455 §4.1). The
// mandatory headers are written first and in a fixed order; Dialer.Header entries
// are appended afterward, skipping any key that would override a mandatory header.
func (d *Dialer) buildRequest(requestURI, hostHeader, key string) []byte {
	var b strings.Builder
	b.WriteString("GET ")
	b.WriteString(requestURI)
	b.WriteString(" HTTP/1.1\r\n")
	b.WriteString("Host: ")
	b.WriteString(hostHeader)
	b.WriteString("\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ")
	b.WriteString(key)
	b.WriteString("\r\n")
	if len(d.Subprotocols) > 0 {
		b.WriteString("Sec-WebSocket-Protocol: ")
		b.WriteString(strings.Join(d.Subprotocols, ", "))
		b.WriteString("\r\n")
	}
	if d.Compression {
		b.WriteString("Sec-WebSocket-Extensions: ")
		b.WriteString(clientDeflateOffer())
		b.WriteString("\r\n")
	}
	for k, vs := range d.Header {
		if _, mandatory := mandatoryRequestHeaders[http.CanonicalHeaderKey(k)]; mandatory {
			continue
		}
		for _, v := range vs {
			b.WriteString(k)
			b.WriteString(": ")
			b.WriteString(v)
			b.WriteString("\r\n")
		}
	}
	b.WriteString("\r\n")
	return []byte(b.String())
}

// finishHandshake validates the server's response (RFC 6455 §4.1) and, on
// success, constructs the client *Conn over the SAME bufio.Reader used to read
// the response (preserving any pipelined post-101 frames). Every validation
// failure returns an error wrapping ErrBadHandshake; the caller closes the
// transport and surfaces resp for inspection.
func (d *Dialer) finishHandshake(transport net.Conn, br *bufio.Reader, resp *http.Response, key string) (*Conn, error) {
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return nil, fmt.Errorf("%w: unexpected HTTP status %s", ErrBadHandshake, resp.Status)
	}
	if !httphead.TokenListContains(resp.Header["Connection"], "upgrade") {
		return nil, fmt.Errorf("%w: 'Connection' header missing 'upgrade' token", ErrBadHandshake)
	}
	if !httphead.TokenListContains(resp.Header["Upgrade"], "websocket") {
		return nil, fmt.Errorf("%w: 'Upgrade' header missing 'websocket' token", ErrBadHandshake)
	}
	if resp.Header.Get("Sec-WebSocket-Accept") != httphead.ComputeAcceptKey(key) {
		return nil, fmt.Errorf("%w: Sec-WebSocket-Accept mismatch", ErrBadHandshake)
	}

	// Subprotocol: the server may select AT MOST ONE, and only from what we
	// offered (RFC 6455 §4.1). Parse across every Sec-WebSocket-Protocol header
	// line — a server returning more than one token (split across lines or not)
	// is non-conformant — and reject an unsolicited or mismatched selection.
	var subprotocol string
	if selected := httphead.ParseTokenList(resp.Header.Values("Sec-WebSocket-Protocol")); len(selected) > 0 {
		if len(selected) > 1 {
			return nil, fmt.Errorf("%w: server selected %d subprotocols, at most one allowed", ErrBadHandshake, len(selected))
		}
		subprotocol = selected[0]
		if !containsString(d.Subprotocols, subprotocol) {
			return nil, fmt.Errorf("%w: server selected unoffered subprotocol %q", ErrBadHandshake, subprotocol)
		}
	}

	// Compression decided from the RESPONSE, never the offer. A server that
	// returns an extension we did not offer (Compression false), or an invalid
	// permessage-deflate response, fails the handshake (RFC 7692 §5.1).
	var compression bool
	if extHeaders := resp.Header.Values("Sec-WebSocket-Extensions"); len(extHeaders) > 0 {
		if !d.Compression {
			return nil, fmt.Errorf("%w: server returned unsolicited Sec-WebSocket-Extensions", ErrBadHandshake)
		}
		if !applyDeflateResponse(extHeaders) {
			return nil, fmt.Errorf("%w: invalid permessage-deflate response", ErrBadHandshake)
		}
		compression = true
	}

	return newConn(transport, br, false, connOpts{
		subprotocol:     subprotocol,
		writeBufferSize: d.WriteBufferSize,
		maxMessageSize:  d.maxMessageSize(),
		compression:     compression,
		flateFactory:    d.FlateFactory,
	}), nil
}

// maxMessageSize resolves the configured inbound limit, applying the 32 MiB
// default when unset — the mirror of Upgrader.maxMessageSize.
func (d *Dialer) maxMessageSize() int64 {
	if d.MaxMessageSize > 0 {
		return d.MaxMessageSize
	}
	return defaultMaxMessageSize
}

// containsString reports whether s appears in list (case-sensitive: subprotocol
// names are case-sensitive, RFC 6455 §4.1).
func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
