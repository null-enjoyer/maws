package maws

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

// Dialer establishes client-side WebSocket connections. The zero value is a
// usable dialer; fields left at their zero value fall back to package defaults.
// A Dialer is safe for concurrent use once configured.
type Dialer struct {
	// Subprotocols is the ordered list of subprotocols offered to the server
	// in the Sec-WebSocket-Protocol request header, most preferred first.
	Subprotocols []string

	// Compression enables negotiation of the permessage-deflate extension.
	// When false, no Sec-WebSocket-Extensions offer is sent.
	Compression bool

	// FlateFactory supplies the flate compressor/decompressor used when
	// permessage-deflate is negotiated. Nil selects the default factory.
	FlateFactory FlateFactory

	// MaxMessageSize is the maximum size, in bytes, of an inbound message.
	// Values <= 0 select defaultMaxMessageSize.
	MaxMessageSize int64

	// ReadBufferSize is the size of the connection's read buffer in bytes.
	// Values <= 0 select the default.
	ReadBufferSize int
	// WriteBufferSize is the size of the connection's write buffer in bytes.
	// Values <= 0 select the default.
	WriteBufferSize int

	// TLSConfig is used for wss connections. It is cloned before use, so the
	// caller's value is never mutated; a nil config uses a fresh default.
	TLSConfig *tls.Config

	// NetDial, when non-nil, establishes the underlying TCP connection.
	// When nil, a zero-value net.Dialer is used.
	NetDial func(ctx context.Context, network, addr string) (net.Conn, error)

	// HandshakeTimeout bounds the whole handshake. It is applied only when the
	// supplied context carries no deadline of its own.
	HandshakeTimeout time.Duration

	// Header carries extra HTTP headers to send with the upgrade request.
	// Headers reserved for the WebSocket handshake (see mandatoryRequestHeaders)
	// are ignored and cannot be overridden.
	Header http.Header
}

// DefaultDialer is the zero-value Dialer used by the package-level Dial.
var DefaultDialer = &Dialer{}

// ErrBadHandshake is returned (wrapped) when the server's upgrade response is
// not a valid WebSocket handshake. Callers may test for it with errors.Is.
var ErrBadHandshake = errors.New("ws: bad handshake")

// mandatoryRequestHeaders is the set of canonicalized header names that the
// handshake controls itself; entries supplied via Dialer.Header are skipped so
// they cannot clobber the generated values.
var mandatoryRequestHeaders = map[string]struct{}{
	"Host":                     {},
	"Upgrade":                  {},
	"Connection":               {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Protocol":   {},
	"Sec-Websocket-Extensions": {},
}

// Dial connects to the WebSocket server at urlStr using DefaultDialer.
// It is shorthand for DefaultDialer.Dial.
func Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	return DefaultDialer.Dial(ctx, urlStr)
}

// Dial connects to the WebSocket server at urlStr (a ws:// or wss:// URL),
// performs the opening handshake, and returns the established Conn. The
// *http.Response holds the server's handshake response and is non-nil whenever
// a response was read, even on handshake failure, so the caller can inspect it.
func (d *Dialer) Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	addr, hostname, hostHeader, requestURI, secure, err := d.parseDialURL(urlStr)
	if err != nil {
		return nil, nil, err
	}

	// Apply HandshakeTimeout only as a fallback: a caller-supplied deadline
	// always takes precedence over the dialer's timeout.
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

// DialConn performs the WebSocket opening handshake over an already-established
// connection nc, using urlStr only to derive the request target and Host header.
// No dialing or TLS setup is done; the caller owns the transport. This is useful
// for custom transports, proxies, or pre-negotiated TLS connections.
func (d *Dialer) DialConn(ctx context.Context, nc net.Conn, urlStr string) (*Conn, *http.Response, error) {
	// Only the request URI and Host header are needed; addr/secure are unused
	// because the transport is supplied by the caller.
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

// parseDialURL splits a ws:// or wss:// URL into the pieces the dialer needs:
// addr is the host:port to connect to, hostname is the bare host (also used as
// the TLS server name), hostHeader is the value for the Host request header,
// requestURI is the request-target (path plus optional query), and secure
// reports whether TLS is required. An unsupported scheme is an error.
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
	// Omit the port from the Host header when it is the scheme default, per
	// HTTP convention; include it only for non-default ports.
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

// handshakeOver runs the opening handshake over an established transport: it
// generates the Sec-WebSocket-Key, writes the upgrade request, reads and
// validates the response, and on success returns the wrapped Conn. The transport
// is closed on any failure. The bufio.Reader created here is handed to the Conn
// so any bytes already buffered past the response headers are not lost.
func (d *Dialer) handshakeOver(transport net.Conn, requestURI, hostHeader string, deadline time.Time, hasDeadline bool) (*Conn, *http.Response, error) {
	// Bound the whole handshake by the deadline; cleared again on success.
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

	readBufSize := d.ReadBufferSize
	if readBufSize <= 0 {
		readBufSize = defaultWriteBufferSize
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
		// resp is returned so the caller can inspect the rejecting response.
		return nil, resp, err
	}

	// Clear the handshake deadline; per-operation deadlines take over afterward.
	if hasDeadline {
		_ = transport.SetDeadline(time.Time{})
	}
	return c, resp, nil
}

// dialTransport opens the underlying TCP connection to addr (via NetDial when
// set, otherwise net.Dialer) and, for secure connections, performs the TLS
// handshake and returns the *tls.Conn. The TLS config is cloned so the caller's
// config is never mutated, and ServerName defaults to hostname for SNI and
// certificate verification.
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

	// Clone the caller's config (or start fresh) so we can set ServerName
	// without mutating shared state.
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

// buildRequest serializes the HTTP/1.1 GET upgrade request as raw bytes: the
// request line, the mandatory WebSocket headers (including the supplied key),
// the optional subprotocol and permessage-deflate offers, and finally any
// caller-provided headers that are not handshake-reserved.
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
		// Skip handshake-reserved headers so user values cannot override the
		// generated Host/Upgrade/Sec-WebSocket-* fields above.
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

// finishHandshake validates the server's upgrade response against RFC 6455:
// it requires a 101 status, the Connection/Upgrade tokens, and a matching
// Sec-WebSocket-Accept derived from key. It then resolves the negotiated
// subprotocol and permessage-deflate state and, on success, constructs the
// client Conn. Any validation failure returns an error wrapping ErrBadHandshake.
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
	// Confirm the server proved it understood the handshake by echoing the
	// expected accept key computed from our Sec-WebSocket-Key.
	if resp.Header.Get("Sec-WebSocket-Accept") != httphead.ComputeAcceptKey(key) {
		return nil, fmt.Errorf("%w: Sec-WebSocket-Accept mismatch", ErrBadHandshake)
	}

	var subprotocol string
	if selected := httphead.ParseTokenList(resp.Header.Values("Sec-WebSocket-Protocol")); len(selected) > 0 {
		// The server must pick at most one, and only from what we offered.
		if len(selected) > 1 {
			return nil, fmt.Errorf("%w: server selected %d subprotocols, at most one allowed", ErrBadHandshake, len(selected))
		}
		subprotocol = selected[0]
		if !containsString(d.Subprotocols, subprotocol) {
			return nil, fmt.Errorf("%w: server selected unoffered subprotocol %q", ErrBadHandshake, subprotocol)
		}
	}

	var compression bool
	if extHeaders := resp.Header.Values("Sec-WebSocket-Extensions"); len(extHeaders) > 0 {
		// Reject extensions we never offered, then validate the deflate params.
		if !d.Compression {
			return nil, fmt.Errorf("%w: server returned unsolicited Sec-WebSocket-Extensions", ErrBadHandshake)
		}
		if !applyDeflateResponse(extHeaders) {
			return nil, fmt.Errorf("%w: invalid permessage-deflate response", ErrBadHandshake)
		}
		compression = true
	}

	// isServer=false: this is a client connection, so outbound frames are masked.
	return newConn(transport, br, false, connOpts{
		subprotocol:     subprotocol,
		writeBufferSize: d.WriteBufferSize,
		maxMessageSize:  d.maxMessageSize(),
		compression:     compression,
		flateFactory:    d.FlateFactory,
	}), nil
}

// maxMessageSize returns the configured MaxMessageSize, or defaultMaxMessageSize
// when it is unset (<= 0).
func (d *Dialer) maxMessageSize() int64 {
	if d.MaxMessageSize > 0 {
		return d.MaxMessageSize
	}
	return defaultMaxMessageSize
}

// containsString reports whether list contains s.
func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
