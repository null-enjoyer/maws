// Package ws is a fast, low-allocation WebSocket library implementing RFC 6455.
// It is primarily a server library (two server runtimes, below) and also ships a
// client: a Dialer performs the RFC 6455 §4.1 handshake and returns the same
// *Conn the server side uses, with masking flipped to the client direction (it
// masks its writes and requires unmasked server frames). Dial (over the package
// DefaultDialer) is the convenience entry point. Everything below runs over one
// shared, allocation-free leaf codec (internal/{frame,utf8x,httphead,pool,pmd}):
//
//   - The blocking runtime (default): an Upgrader turns an *http.Request into a
//     *Conn, and you drive it from a per-connection goroutine. Conn.NextReader
//     STREAMS a message as an io.Reader (multi-MB safe, never buffered whole) and
//     Conn.ReadMessage is the whole-message convenience wrapper;
//     WriteMessage/NextWriter drive a single-buffer, single-syscall frame codec.
//     This is the throughput leader and the Autobahn gate.
//
//   - The epoll Engine (opt-in, NewEngine): an event-driven runtime with NO
//     goroutine per connection (epoll on Linux), built for 1M-idle-connection
//     memory scale. It delivers each COMPLETE inbound message to Handler.Handle
//     (whole-message, not streaming — the event loop cannot block mid-message) and
//     reuses the blocking Conn's write path unchanged. Off Linux the Engine falls
//     back to a goroutine-per-connection driver (engine_other.go) so the SAME
//     Handler API compiles and runs everywhere. An Engine-delivered Conn is
//     write-only (see Conn / Handler).
//
// The protocol state machine — frame reassembly, fragmentation, control-frame
// interleaving, the close handshake, automatic pong replies, fail-fast UTF-8
// validation of text messages, the read-size limit, and masking-direction
// enforcement — exists in two mirrored forms guarded by a differential test (see
// the arch notes): a PULL machine the blocking Conn drives (read.go/compress.go)
// and a PUSH machine the Engine drives (internal/proto).
//
// Control frames are NOT exposed as message types. An incoming ping is answered
// with a pong automatically; an incoming pong is ignored; an incoming close
// surfaces (blocking) as a read error whose code can be read with CloseStatus, or
// (Engine) as the HandleClose cause.
//
// permessage-deflate (RFC 7692) is supported when Upgrader.Compression is set:
// the server negotiates the extension with no context takeover in either
// direction, decompresses inbound RSV1 messages, and compresses outbound
// text/binary messages (see compress.go).
package ws

import (
	"errors"
	"strconv"
)

// MessageType identifies the kind of a WebSocket data message. Only the two
// data opcodes defined by RFC 6455 §11.8 are exposed; control opcodes
// (close/ping/pong) are handled internally and never surface as a MessageType.
type MessageType uint8

const (
	// Text is a UTF-8 text data message (RFC 6455 §11.8 opcode 0x1). Its
	// payload is validated as strict UTF-8 (RFC 3629) on the read path.
	Text MessageType = 1
	// Binary is a binary data message (RFC 6455 §11.8 opcode 0x2).
	Binary MessageType = 2
)

// StatusCode is a WebSocket close status code (RFC 6455 §7.4). It is a signed
// int (not uint16) so CloseStatus can return -1 for "not a peer close" without
// colliding with any real 16-bit code — a peer may legitimately send 65535
// (Autobahn 7.13.2). The named constants below are the subset this library
// originates; any IANA-registered or private-use code (1000–1015, 3000–4999)
// can appear on a received close frame and is reported through CloseStatus.
type StatusCode int

// Close status codes originated by this library (RFC 6455 §7.4.1).
const (
	StatusNormalClosure   StatusCode = 1000
	StatusGoingAway       StatusCode = 1001
	StatusProtocolError   StatusCode = 1002
	StatusUnsupportedData StatusCode = 1003
	StatusInvalidPayload  StatusCode = 1007
	StatusPolicyViolation StatusCode = 1008
	StatusMessageTooBig   StatusCode = 1009
	StatusInternalError   StatusCode = 1011
)

// statusNoStatusReceived (1005) is reported for an empty close payload and MUST
// NOT be sent on the wire (RFC 6455 §7.4.1). It is never named in the public
// surface but the protocol needs it.
const statusNoStatusReceived StatusCode = 1005

// StatusNoClose is the CloseStatus result for an error that is not a graceful
// peer close — a self-detected protocol violation, a transport failure, or any
// non-websocket error. It cannot collide with a real close code.
const StatusNoClose StatusCode = -1

// closeError is the read-side error returned when the peer sends a Close frame.
// It is the ONLY error type CloseStatus inspects: self-detected protocol
// violations (1002/1007/1009) and transport failures use distinct sentinels so
// CloseStatus reports them as "not a peer close" (-1).
type closeError struct {
	code   StatusCode
	reason string
}

func (e *closeError) Error() string {
	s := "ws: peer closed with status " + strconv.Itoa(int(e.code))
	if e.reason != "" {
		s += ": " + e.reason
	}
	return s
}

// CloseStatus returns the status code from the peer's Close frame carried by a
// read error, or StatusNoClose (-1) if err is not a websocket close — including
// self-detected protocol violations and transport errors, which are failures
// rather than a graceful close from the peer.
//
// An empty close payload is reported as 1005 ("no status received",
// RFC 6455 §7.4.1).
func CloseStatus(err error) StatusCode {
	var ce *closeError
	if errors.As(err, &ce) {
		return ce.code
	}
	return StatusNoClose
}
