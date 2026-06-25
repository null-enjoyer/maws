package maws

import (
	"errors"
	"strconv"
)

type MessageType uint8

const (
	Text   MessageType = 1
	Binary MessageType = 2
)

type StatusCode int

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

const statusNoStatusReceived StatusCode = 1005

const StatusNoClose StatusCode = -1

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

func CloseStatus(err error) StatusCode {
	var ce *closeError
	if errors.As(err, &ce) {
		return ce.code
	}
	return StatusNoClose
}
