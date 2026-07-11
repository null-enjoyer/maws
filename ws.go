package maws

import (
	"errors"
	"strconv"
)

// MessageType identifies the kind of payload carried by a WebSocket data
// message, mapping to the RFC 6455 data-frame opcodes
type MessageType uint8

// Text and Binary are the RFC 6455 data-message types
const (
	Text   MessageType = 1 // UTF-8 text message (opcode 0x1)
	Binary MessageType = 2 // binary message (opcode 0x2)
)

// StatusCode is a WebSocket close status code as defined in RFC 6455 §7.4
type StatusCode int

// StatusNormalClosure and the codes below are the RFC 6455 §7.4.1 close codes
const (
	StatusNormalClosure   StatusCode = 1000 // normal closure; purpose fulfilled
	StatusGoingAway       StatusCode = 1001 // endpoint is going away (e.g. server shutdown)
	StatusProtocolError   StatusCode = 1002 // protocol error detected
	StatusUnsupportedData StatusCode = 1003 // received data of a type it cannot accept
	StatusInvalidPayload  StatusCode = 1007 // message payload was not consistent with its type (e.g. invalid UTF-8)
	StatusPolicyViolation StatusCode = 1008 // message violated an endpoint policy
	StatusMessageTooBig   StatusCode = 1009 // message exceeded the configured size limit
	StatusInternalError   StatusCode = 1011 // unexpected condition prevented the request from being fulfilled
)

// statusNoStatusReceived is the reserved code (RFC 6455 §7.4.1) meaning the peer
// sent a Close with no status code. It never appears on the wire; a Close with
// this code is sent as an empty payload
const statusNoStatusReceived StatusCode = 1005

// StatusNoClose is the value returned by CloseStatus when the error does not
// represent a WebSocket close handshake
const StatusNoClose StatusCode = -1

// closeError reports that the peer closed the connection with a Close frame,
// carrying the received status code and optional reason text
type closeError struct {
	code   StatusCode // status code received in the peer's Close frame
	reason string     // optional human-readable reason text
}

// Error implements the error interface, rendering the close status and reason
func (e *closeError) Error() string {
	s := "ws: peer closed with status " + strconv.Itoa(int(e.code))
	if e.reason != "" {
		s += ": " + e.reason
	}
	return s
}

// CloseStatus extracts the WebSocket close status code from err. If err (or any
// error it wraps) originated from the peer sending a Close frame, the received
// status code is returned; otherwise it returns StatusNoClose
func CloseStatus(err error) StatusCode {
	var ce *closeError
	if errors.As(err, &ce) {
		return ce.code
	}
	return StatusNoClose
}
