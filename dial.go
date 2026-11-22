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

// defaultReadBufferSize applies when Dialer.ReadBufferSize is unset
const defaultReadBufferSize = 4096

// Dialer establishes client-side WebSocket connections. The zero value is a
// usable dialer. A Dialer is safe for concurrent use once configured.
// Response status lines and headers are limited to 64 KiB and 256 fields.
// Extension and subprotocol lists have the same fixed limits as [Upgrader].
type Dialer struct {
	// Subprotocols is the ordered list of subprotocols offered to the server
	// in the Sec-WebSocket-Protocol request header, most preferred first
	Subprotocols []string

	// Compression enables negotiation of the permessage-deflate extension
	// When false, no Sec-WebSocket-Extensions offer is sent
	Compression bool

	// FlateFactory supplies the compressor for outgoing permessage-deflate
	// messages. Nil selects [compress/flate]. Incoming messages always use the
	// built-in inflater. See [FlateFactory] for the adapter contract.
	FlateFactory FlateFactory

	// MaxMessageSize is the maximum decoded inbound message size in bytes.
	// Values <= 0 select the default 32 MiB limit
	MaxMessageSize int64

	// MaxCompressedMessageSize bounds compressed inbound payload bytes before
	// inflation, excluding frame headers and control frames. Values <= 0 select
	// the default 64 MiB budget, independently of MaxMessageSize
	MaxCompressedMessageSize int64

	// ReadBufferSize is the size of the connection's read buffer in bytes
	// Values <= 0 select 4096 bytes
	ReadBufferSize int
	// WriteBufferSize is the size of the connection's write buffer in bytes
	// Values <= 0 select 4096 bytes
	WriteBufferSize int

	// TLSConfig is used for wss connections. It is cloned before use so the
	// caller's value is never mutated, and a nil config uses a fresh default.
	TLSConfig *tls.Config

	// NetDial, when non-nil, establishes the underlying TCP connection
	// When nil, a zero-value net.Dialer is used
	NetDial func(ctx context.Context, network, addr string) (net.Conn, error)

	// HandshakeTimeout bounds dialing and the handshake when the context has no
	// deadline. Values <= 0 add no timeout.
	HandshakeTimeout time.Duration

	// Header carries extra HTTP headers for the upgrade request. Host, Upgrade,
	// Connection, Sec-WebSocket-Version, Sec-WebSocket-Key, Sec-WebSocket-Protocol
	// and Sec-WebSocket-Extensions are ignored. Use Host, Subprotocols and
	// Compression to configure the corresponding handshake fields.
	Header http.Header

	// Host, when non-empty, overrides the Host header sent with the upgrade
	// request, replacing the value derived from the URL
	Host string
}

// DefaultDialer is the zero-value [Dialer] used by [Dial]
var DefaultDialer = &Dialer{}

// ErrBadHandshake is returned (wrapped) when the server's upgrade response is
// not a valid WebSocket handshake. Callers may test for it with [errors.Is].
var ErrBadHandshake = errors.New("ws: bad handshake")

// mandatoryRequestHeaders are the canonical header names the handshake controls
// itself, skipped when supplied via Dialer.Header
var mandatoryRequestHeaders = map[string]struct{}{
	"Host":                     {},
	"Upgrade":                  {},
	"Connection":               {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Protocol":   {},
	"Sec-Websocket-Extensions": {},
}

// Dial connects to urlStr using [DefaultDialer]. See [Dialer.Dial] for response handling.
func Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	return DefaultDialer.Dial(ctx, urlStr)
}

// Dial connects to the WebSocket server at urlStr (a ws:// or wss:// URL),
// performs the opening handshake, and returns the established Conn. The
// *http.Response holds the server's handshake response and is non-nil whenever
// a response was read, even on handshake failure, so the caller can inspect it
func (d *Dialer) Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	addr, hostname, hostHeader, requestURI, secure, err := d.parseDialURL(urlStr)
	if err != nil {
		return nil, nil, err
	}

	// A caller-supplied deadline takes precedence over HandshakeTimeout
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

	return d.handshakeOver(ctx, transport, requestURI, hostHeader, deadline, hasDeadline, true)
}

// DialConn performs the WebSocket opening handshake over an already-established
// connection nc, using urlStr only to derive the request target and Host header.
// No dialing or TLS setup is done and the caller owns the transport. This is
// useful for custom transports, proxies, or pre-negotiated TLS connections.
// Handshake cleanup leaves nc open and attempts to clear its deadline.
// Cancellation closes nc if it rejects the expired deadline used to interrupt I/O.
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
	return d.handshakeOver(ctx, nc, requestURI, hostHeader, deadline, hasDeadline, false)
}

// parseDialURL splits a ws:// or wss:// URL into the dial address, hostname (TLS
// server name), Host header, request-target, and secure flag. An unsupported
// scheme is an error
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
	// Keep IPv6 literals bracketed, and omit the port only when it is the default
	hostHeader = net.JoinHostPort(hostname, port)
	if port == defaultPort {
		if i := strings.LastIndexByte(hostHeader, ':'); i != -1 {
			hostHeader = hostHeader[:i]
		}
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

// handshakeOver runs the opening handshake over an established transport,
// returning the wrapped Conn on success. ownsTransport reports whether this
// dialer created the transport, in which case it is closed on failure. Ordinary
// cleanup leaves caller-supplied transports open and attempts to clear their deadline.
// Cancellation can close either kind if it rejects an expired deadline. The
// bufio.Reader is handed to the Conn so bytes buffered past the response headers
// are not lost.
func (d *Dialer) handshakeOver(ctx context.Context, transport net.Conn, requestURI, hostHeader string, deadline time.Time, hasDeadline, ownsTransport bool) (*Conn, *http.Response, error) {
	if d.Host != "" {
		hostHeader = d.Host
	}

	// failCleanup closes owned transports and attempts to clear the handshake
	// deadline on caller-owned ones. Cancellation may already have closed a
	// transport that rejected an expired deadline.
	failCleanup := func() {
		if ownsTransport {
			_ = transport.Close()
		} else {
			_ = transport.SetDeadline(time.Time{})
		}
	}
	ioErr := func(err error, msg string) error {
		failCleanup()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf(msg, err)
	}

	// Apply the handshake deadline before the cancellation watcher can replace it
	// with an expired deadline
	watched := ctx.Done() != nil
	if hasDeadline {
		if err := transport.SetDeadline(deadline); err != nil && !watched {
			failCleanup()
			return nil, nil, fmt.Errorf("ws: set handshake deadline: %w", err)
		}
	}

	// Interrupt the blocking handshake I/O when the context is done, closing a
	// transport that rejects a past deadline
	stop := make(chan struct{})
	watcherDone := make(chan struct{})
	if watched {
		go func() {
			defer close(watcherDone)
			select {
			case <-ctx.Done():
				if err := transport.SetDeadline(time.Unix(1, 0)); err != nil {
					_ = transport.Close()
				}
			case <-stop:
			}
		}()
	} else {
		close(watcherDone)
	}
	stopWatcher := func() {
		close(stop)
		<-watcherDone
	}

	key, err := httphead.GenerateKey()
	if err != nil {
		stopWatcher()
		failCleanup()
		return nil, nil, fmt.Errorf("ws: cannot generate Sec-WebSocket-Key: %w", err)
	}

	req, err := d.buildRequest(requestURI, hostHeader, key)
	if err != nil {
		stopWatcher()
		failCleanup()
		return nil, nil, err
	}
	if _, err := transport.Write(req); err != nil {
		stopWatcher()
		return nil, nil, ioErr(err, "ws: write handshake request: %w")
	}

	readBufSize := d.ReadBufferSize
	if readBufSize <= 0 {
		readBufSize = defaultReadBufferSize
	}
	responseReader := &handshakeResponseReader{transport: transport, remaining: maxResponseHeaderBytes}
	br := bufio.NewReaderSize(responseReader, readBufSize)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		stopWatcher()
		if errors.Is(err, errResponseHeaderLimit) {
			err = fmt.Errorf("%w: %w", ErrBadHandshake, err)
		}
		return nil, nil, ioErr(err, "ws: read handshake response: %w")
	}

	c, err := d.finishHandshake(transport, br, resp, key)
	if err != nil {
		stopWatcher()
		failCleanup()
		return nil, resp, err
	}

	stopWatcher()
	// Clear the handshake deadline so per-operation deadlines take over
	if hasDeadline || watched {
		_ = transport.SetDeadline(time.Time{})
	}
	return c, resp, nil
}

// dialTransport opens the TCP connection to addr (via NetDial when set) and, for
// secure connections, performs the TLS handshake. The TLS config is cloned so the
// caller's is never mutated, and ServerName defaults to hostname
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

	// Clone (or start fresh) so setting ServerName does not mutate shared state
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

// buildRequest serializes the HTTP/1.1 GET upgrade request: request line,
// mandatory WebSocket headers (with key), optional subprotocol and deflate
// offers, and any non-reserved caller headers. Every value that reaches the
// byte stream is validated first so a header carrying CR, LF, NUL, or other
// control characters cannot split or inject the request
func (d *Dialer) buildRequest(requestURI, hostHeader, key string) ([]byte, error) {
	if !validHeaderValue(hostHeader) {
		return nil, fmt.Errorf("ws: invalid Host header value %q", hostHeader)
	}
	for _, sp := range d.Subprotocols {
		if !validToken(sp) {
			return nil, fmt.Errorf("ws: invalid subprotocol token %q", sp)
		}
	}
	for k, vs := range d.Header {
		if _, mandatory := mandatoryRequestHeaders[http.CanonicalHeaderKey(k)]; mandatory {
			continue
		}
		if !validToken(k) {
			return nil, fmt.Errorf("ws: invalid header name %q", k)
		}
		for _, v := range vs {
			if !validHeaderValue(v) {
				return nil, fmt.Errorf("ws: invalid value for header %q", k)
			}
		}
	}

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
	return []byte(b.String()), nil
}

// validToken reports whether s is a non-empty RFC 7230 token (tchar only),
// the charset permitted for a header field-name or a subprotocol name
func validToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isTokenChar(s[i]) {
			return false
		}
	}
	return true
}

// isTokenChar reports whether b is an RFC 7230 tchar
func isTokenChar(b byte) bool {
	switch b {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

// validHeaderValue reports whether s is safe to serialize as an HTTP field
// value. It rejects CR, LF, NUL, and other control characters (HTAB aside) that
// could split the request or inject additional headers
func validHeaderValue(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 && b != '\t' {
			return false
		}
		if b == 0x7f {
			return false
		}
	}
	return true
}

// finishHandshake validates the server's upgrade response (101 status,
// Connection/Upgrade tokens, matching Sec-WebSocket-Accept), resolves the
// negotiated subprotocol and deflate state, and constructs the client Conn. Any
// validation failure returns an error wrapping ErrBadHandshake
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

	selected, err := httphead.ParseTokenList(resp.Header.Values("Sec-WebSocket-Protocol"))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadHandshake, err)
	}
	var subprotocol string
	if len(selected) > 0 {
		// The server must pick at most one, and only from what we offered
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
		exts, err := httphead.ParseExtensions(extHeaders)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrBadHandshake, err)
		}
		if !d.Compression {
			return nil, fmt.Errorf("%w: server returned unsolicited Sec-WebSocket-Extensions", ErrBadHandshake)
		}
		if _, ok := httphead.AcceptDeflateResponse(exts); !ok {
			return nil, fmt.Errorf("%w: invalid permessage-deflate response", ErrBadHandshake)
		}
		compression = true
	}

	return newConn(transport, br, false, connOpts{
		subprotocol:              subprotocol,
		writeBufferSize:          d.WriteBufferSize,
		maxMessageSize:           d.maxMessageSize(),
		maxCompressedMessageSize: d.maxCompressedMessageSize(),
		compression:              compression,
		flateFactory:             d.FlateFactory,
	}), nil
}

// maxMessageSize returns MaxMessageSize, or defaultMaxMessageSize when unset
func (d *Dialer) maxMessageSize() int64 {
	if d.MaxMessageSize > 0 {
		return d.MaxMessageSize
	}
	return defaultMaxMessageSize
}

func (d *Dialer) maxCompressedMessageSize() int64 {
	if d.MaxCompressedMessageSize > 0 {
		return d.MaxCompressedMessageSize
	}
	return defaultMaxCompressedMessageSize
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
