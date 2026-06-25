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

type Dialer struct {
	Subprotocols []string

	Compression bool

	FlateFactory FlateFactory

	MaxMessageSize int64

	ReadBufferSize  int
	WriteBufferSize int

	TLSConfig *tls.Config

	NetDial func(ctx context.Context, network, addr string) (net.Conn, error)

	HandshakeTimeout time.Duration

	Header http.Header
}

var DefaultDialer = &Dialer{}

var ErrBadHandshake = errors.New("ws: bad handshake")

var mandatoryRequestHeaders = map[string]struct{}{
	"Host":                     {},
	"Upgrade":                  {},
	"Connection":               {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Protocol":   {},
	"Sec-Websocket-Extensions": {},
}

func Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	return DefaultDialer.Dial(ctx, urlStr)
}

func (d *Dialer) Dial(ctx context.Context, urlStr string) (*Conn, *http.Response, error) {
	addr, hostname, hostHeader, requestURI, secure, err := d.parseDialURL(urlStr)
	if err != nil {
		return nil, nil, err
	}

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
		return nil, resp, err
	}

	if hasDeadline {
		_ = transport.SetDeadline(time.Time{})
	}
	return c, resp, nil
}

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

func (d *Dialer) maxMessageSize() int64 {
	if d.MaxMessageSize > 0 {
		return d.MaxMessageSize
	}
	return defaultMaxMessageSize
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
