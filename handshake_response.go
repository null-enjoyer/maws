package maws

import (
	"errors"
	"io"
)

const (
	maxResponseHeaderBytes  = 64 << 10
	maxResponseHeaderFields = 256
)

var errResponseHeaderLimit = errors.New("ws: handshake response headers exceed resource limits")

// handshakeResponseReader bounds the HTTP header section, then passes through
// body and WebSocket bytes without a limit
type handshakeResponseReader struct {
	transport     io.Reader
	remaining     int
	fields        int
	lineBytes     int
	lineFirst     byte
	sawStatusLine bool
	done          bool
	err           error
}

func (r *handshakeResponseReader) Read(p []byte) (int, error) {
	if r.done {
		return r.transport.Read(p)
	}
	if r.err != nil {
		return 0, r.err
	}
	if len(p) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.transport.Read(p)
	for i, b := range p[:n] {
		r.remaining--
		if b != '\n' {
			if r.lineBytes == 0 {
				r.lineFirst = b
			}
			r.lineBytes++
			continue
		}
		if r.lineBytes == 0 || (r.lineBytes == 1 && r.lineFirst == '\r') {
			r.done = true
			return n, err
		}
		if r.sawStatusLine && r.lineFirst != ' ' && r.lineFirst != '\t' {
			r.fields++
			if r.fields > maxResponseHeaderFields {
				r.err = errResponseHeaderLimit
				return i + 1, r.err
			}
		}
		r.sawStatusLine = true
		r.lineBytes = 0
	}
	if r.remaining == 0 {
		r.err = errResponseHeaderLimit
		return n, r.err
	}
	return n, err
}
