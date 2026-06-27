// Package proto implements the push-mode (event-driven) WebSocket frame parser
// used by the Engine; a differential test pins it identical to the pull-mode
// reader in the parent package.
package proto

import "github.com/null-enjoyer/maws/internal/pmd"

type MessageType uint8

const (
	Text   MessageType = 1
	Binary MessageType = 2
)

type Opcode byte

const (
	Close Opcode = 0x8
	Ping  Opcode = 0x9
	Pong  Opcode = 0xA
)

type Status int

const (
	StatusNormalClosure    Status = 1000
	StatusProtocolError    Status = 1002
	StatusInvalidPayload   Status = 1007
	StatusMessageTooBig    Status = 1009
	StatusNoStatusReceived Status = 1005
)

const defaultMaxMessageSize = 32 << 20

type Config struct {
	IsServer     bool
	Deflate      bool
	ReadLimit    int64
	FlateFactory pmd.FlateFactory
}

type Sink interface {
	Message(typ MessageType, data []byte) error
	Control(op Opcode, data []byte) error
}

type ProtocolError struct {
	Status Status
	Reason string
}

func (e *ProtocolError) Error() string { return "proto: protocol error: " + e.Reason }

type CloseError struct {
	Code   Status
	Reason string
}

func (e *CloseError) Error() string { return "proto: peer close " + itoa(int(e.Code)) }

// EchoPayload returns the 2-byte close code to send back in the closing
// handshake, or nil when there is no code to echo. 1005 (no status received) is
// a synthetic local code that must never appear on the wire, so it echoes empty.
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
