package maws

import (
	"bufio"
	"encoding/binary"
	"testing"
	"unicode/utf8"

	"github.com/null-enjoyer/maws/internal/frame"
)

// A caller reason that is not valid UTF-8 must not reach the wire, since RFC 6455
// 5.5.1 requires the close reason be valid UTF-8
func TestCloseInvalidUTF8ReasonSanitized(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	if err := server.Close(StatusNormalClosure, "\xc3\x28"); err != nil {
		t.Fatalf("Close: %v", err)
	}

	h, payload := readFrame(t, cr)
	if h.Opcode != frame.OpClose {
		t.Fatalf("opcode %#x, want close", h.Opcode)
	}
	if code := binary.BigEndian.Uint16(payload[:2]); code != uint16(StatusNormalClosure) {
		t.Fatalf("close code = %d, want 1000", code)
	}
	if reason := payload[2:]; !utf8.Valid(reason) {
		t.Fatalf("close reason %q is not valid UTF-8", reason)
	}
}

// formatClose drops invalid byte sequences from the reason but keeps the valid
// runs around them
func TestFormatCloseCoercesInvalidUTF8(t *testing.T) {
	buf := formatClose(StatusNormalClosure, "a\xc3\x28b")
	reason := buf[2:]
	if !utf8.Valid(reason) {
		t.Fatalf("reason %q is not valid UTF-8", reason)
	}
	if string(reason) != "a(b" {
		t.Fatalf("reason = %q, want %q", reason, "a(b")
	}
}
