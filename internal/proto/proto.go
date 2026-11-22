// Package proto implements the push-mode WebSocket frame parser used by the
// Engine, pinned identical to the pull-mode reader by a differential test
package proto

import "github.com/null-enjoyer/maws/internal/pmd"

// MessageType is the kind of a completed data message (text or binary)
type MessageType uint8

// Data message types
const (
	Text   MessageType = 1
	Binary MessageType = 2
)

// Opcode is a WebSocket control-frame opcode
type Opcode byte

// Control-frame opcodes
const (
	Close Opcode = 0x8
	Ping  Opcode = 0x9
	Pong  Opcode = 0xA
)

// Status is a WebSocket close status code
type Status int

// Close status codes. 1005 is a synthetic local code that never appears on the wire
const (
	StatusNormalClosure    Status = 1000
	StatusProtocolError    Status = 1002
	StatusInvalidPayload   Status = 1007
	StatusMessageTooBig    Status = 1009
	StatusNoStatusReceived Status = 1005
)

// Config configures a Parser
type Config struct {
	IsServer            bool
	Deflate             bool
	ReadLimit           int64
	CompressedReadLimit int64 // compressed payload budget, <= 0 disables the check
	FlateFactory        pmd.FlateFactory
	// Lender, when set, supplies heap-tier reassembly buffers and takes them
	// back once each message is delivered. It must be used only by the
	// goroutine that drives the parser.
	Lender *Lender
}

// Sink receives completed messages and control frames from a Parser
type Sink interface {
	Message(typ MessageType, data []byte) error
	Control(op Opcode, data []byte) error
}

// ProtocolError is a fatal protocol violation carrying the close status to report
type ProtocolError struct {
	Status Status
	Reason string
}

func (e *ProtocolError) Error() string { return "proto: protocol error: " + e.Reason }

// CloseError reports a close frame received from the peer
type CloseError struct {
	Code   Status
	Reason string
}

func (e *CloseError) Error() string { return "proto: peer close " + itoa(int(e.Code)) }

// EchoPayload returns the 2-byte close code to echo in the closing handshake,
// or nil for 1005 (synthetic local code that must never appear on the wire)
func (e *CloseError) EchoPayload() []byte {
	if e.Code == StatusNoStatusReceived {
		return nil
	}
	return []byte{byte(uint16(e.Code) >> 8), byte(uint16(e.Code))}
}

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
