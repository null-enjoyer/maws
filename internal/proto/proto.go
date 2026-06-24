// Package proto is the PUSH-MODE RFC 6455 protocol parser: the framing/
// reassembly state machine that the (stage-2b) epoll Engine drives instead of
// the blocking Conn's pull-mode read path. Where conn.go's read.go pulls bytes
// with io.ReadFull, a Parser is HANDED whatever bytes an event loop read off the
// socket and must consume every complete frame while BUFFERING any partial frame
// (header or payload split across reads) for the next call.
//
// It makes the IDENTICAL protocol decisions as the blocking read path (read.go +
// compress.go, Autobahn §1-13 green) and reuses the same leaf codecs
// (internal/frame, internal/utf8x, internal/pmd): RSV without a negotiated
// extension, reserved opcodes, fragmented/oversized control frames, orphan
// continuations / interleaved data opcodes, masking-direction enforcement,
// non-minimal length encodings, the close-frame validation precedence, fail-fast
// incremental UTF-8 on text, the read limit, automatic pong, ignored pong, and
// permessage-deflate (RSV1 on the first data frame) with a zip-bomb cap and
// UTF-8 validation of the DECOMPRESSED bytes.
//
// # Ownership / buffering model
//
// A Parser OWNS its buffering: Parse consumes the ENTIRE input slice on success
// (returning consumed == len(in)) and stashes any trailing partial frame in
// per-component scratch (a fixed header buffer, a control-payload buffer, and a
// reassembly/compression buffer). The caller never re-feeds an unconsumed tail;
// it simply calls Parse again with the next chunk of bytes. A frame whose header
// OR payload is split across any number of Parse calls is reassembled
// transparently. On a protocol violation or a peer close, consumed marks where
// parsing stopped (the remaining bytes are irrelevant — the connection is
// closing).
//
// # Zero-copy aliasing contract
//
// To exploit the event loop's reusable read buffer, a SINGLE-FRAME, uncompressed
// data message is delivered to Sink.Message by ALIASING the input slice (no
// copy); masked payloads are unmasked IN PLACE in that input slice. Multi-frame
// or compressed messages are reassembled into a Parser-owned buffer and the
// delivered slice aliases THAT buffer. In both cases the slice handed to
// Sink.Message (and the control payload handed to Sink.Control) is valid ONLY for
// the duration of the callback: the next message reuses the reassembly buffer and
// later frames in the same Parse call may overwrite the input. A sink that needs
// the bytes beyond the callback must copy them. Because Parse unmasks in place,
// the caller must treat the input slice as consumed/mutated once Parse returns.
package proto

import "github.com/null-enjoyer/maws/internal/pmd"

// MessageType identifies a completed WebSocket data message handed to
// Sink.Message. Only the two RFC 6455 §11.8 data opcodes are surfaced; control
// opcodes are delivered through Sink.Control or returned as a close/error. The
// Engine maps these to ws.MessageType in stage 2b.
type MessageType uint8

const (
	// Text is a UTF-8 text data message (opcode 0x1), validated as strict
	// UTF-8 (RFC 3629) — incrementally on the raw payload for an uncompressed
	// message, on the decompressed bytes for a permessage-deflate message.
	Text MessageType = 1
	// Binary is a binary data message (opcode 0x2).
	Binary MessageType = 2
)

// Opcode is a control-frame opcode handed to Sink.Control. Close is NOT
// delivered through Sink.Control — it terminates the stream and carries a
// validated status the driver must echo, so it is surfaced as a *CloseError
// returned by Parse (keeping echo+teardown atomic). Only Ping and Pong reach
// Sink.Control.
type Opcode byte

const (
	// Close is the close opcode (0x8). Listed for completeness; received close
	// frames surface as *CloseError, not via Sink.Control.
	Close Opcode = 0x8
	// Ping is the ping opcode (0x9): the driver replies with a pong echoing the
	// payload (RFC 6455 §5.5.2).
	Ping Opcode = 0x9
	// Pong is the pong opcode (0xA): the driver ignores it (RFC 6455 §5.5.3).
	Pong Opcode = 0xA
)

// Status is a WebSocket close status code (RFC 6455 §7.4). It is a signed int so
// it never collides with a real 16-bit code; the Engine maps it to ws.StatusCode
// in stage 2b.
type Status int

// Close status codes this parser originates or reports (RFC 6455 §7.4.1).
const (
	// StatusNormalClosure (1000) is a normal close.
	StatusNormalClosure Status = 1000
	// StatusProtocolError (1002) fails a framing/protocol violation.
	StatusProtocolError Status = 1002
	// StatusInvalidPayload (1007) fails invalid UTF-8 in a text message.
	StatusInvalidPayload Status = 1007
	// StatusMessageTooBig (1009) fails a message that exceeds the read limit /
	// zip-bomb decompression cap.
	StatusMessageTooBig Status = 1009
	// StatusNoStatusReceived (1005) is reported for an empty close payload. It
	// MUST NOT be sent on the wire (RFC 6455 §7.4.1): a clean close carrying it
	// is echoed with an EMPTY payload.
	StatusNoStatusReceived Status = 1005
)

// defaultMaxMessageSize mirrors ws.defaultMaxMessageSize (32 MiB): the zip-bomb
// decompression cap used when the configured read limit is non-positive, so the
// pmd guard is never disabled.
const defaultMaxMessageSize = 32 << 20

// Config is the per-connection parse policy, resolved by the Engine from the
// handshake result (mirroring the Conn's isServer / readDeflate / readLimit
// fields). The zero value is a client parser with no compression and no read
// limit; the Engine constructs a server parser via NewParser.
type Config struct {
	// IsServer selects the masking direction: a server REQUIRES masked client
	// frames and a client requires unmasked server frames (RFC 6455 §5.1).
	IsServer bool
	// Deflate reports that permessage-deflate (RFC 7692) was negotiated, so a
	// first data frame may carry RSV1 to mark the message compressed.
	Deflate bool
	// ReadLimit caps an inbound message in bytes (and is the zip-bomb cap). A
	// message exceeding it fails with close 1009. A non-positive value disables
	// the message-size limit (the decompression cap then falls back to 32 MiB).
	ReadLimit int64
	// FlateFactory selects the permessage-deflate decode engine. nil (the default)
	// uses the in-tree stdlib compress/flate engine via pmd.PoolFor(nil); a non-nil
	// factory routes decompression through that engine's shared pool. Set by the
	// Engine from EngineOptions.Upgrader.FlateFactory; ignored when Deflate is false.
	FlateFactory pmd.FlateFactory
}

// Sink receives completed parse events during a Parse call. Every callback is
// invoked synchronously from within Parse on the Parser's goroutine; a non-nil
// error from any callback aborts Parse and is returned verbatim (the Engine uses
// this to surface a transport write failure from an echo/pong reply).
type Sink interface {
	// Message is invoked once per COMPLETE data message. data aliases the input
	// or the Parser's reassembly buffer and is valid only for the duration of
	// this call (see the package zero-copy contract); copy it to retain it.
	Message(typ MessageType, data []byte) error
	// Control is invoked for each received Ping and Pong (never Close). data is
	// the control payload, valid only for the duration of this call. For a Ping
	// the driver replies with a Pong echoing data; for a Pong it does nothing.
	Control(op Opcode, data []byte) error
}

// ProtocolError is a self-detected RFC 6455 violation: the connection must be
// failed by sending a Close frame carrying Status (1002, 1007, or 1009) and then
// closing the transport. It is distinct from CloseError (a graceful peer close)
// so the driver can tell a self-detected failure from a peer-initiated close.
type ProtocolError struct {
	// Status is the close code to send (StatusProtocolError 1002 /
	// StatusInvalidPayload 1007 / StatusMessageTooBig 1009).
	Status Status
	// Reason is a short human-readable description (not sent on the wire; the
	// reference read path sends empty/short reasons).
	Reason string
}

func (e *ProtocolError) Error() string { return "proto: protocol error: " + e.Reason }

// CloseError is a graceful close received from the peer (a valid Close frame).
// The driver echoes Close with EchoPayload (the same code and no reason, or an
// empty payload for a no-status 1005 close) and then closes the transport.
type CloseError struct {
	// Code is the peer's close code: a valid received code (1000..), or
	// StatusNoStatusReceived (1005) for an empty close payload.
	Code Status
	// Reason is the peer's close reason (validated UTF-8), copied out of the
	// parse buffer so it stays valid after Parse returns.
	Reason string
}

func (e *CloseError) Error() string { return "proto: peer close " + itoa(int(e.Code)) }

// EchoPayload returns the Close-frame payload to echo back (RFC 6455 §5.5.1
// close handshake): the 2-byte big-endian code with no reason, or nil for a
// no-status (1005) close, which is echoed as an empty Close frame.
func (e *CloseError) EchoPayload() []byte {
	if e.Code == StatusNoStatusReceived {
		return nil
	}
	return []byte{byte(uint16(e.Code) >> 8), byte(uint16(e.Code))}
}

// itoa is a tiny dependency-free int->string for the error strings (avoids
// pulling strconv into this hot-path package for a cold error message).
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [12]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
