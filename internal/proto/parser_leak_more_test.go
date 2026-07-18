package proto

import (
	"bytes"
	"errors"
	"testing"

	"github.com/null-enjoyer/maws/internal/pool"
)

func isStatus(err error, want Status) bool {
	var pe *ProtocolError
	return errors.As(err, &pe) && pe.Status == want
}

// TestUTF8RejectAfterPoolingReleasesMsgRefs drives a fragmented text message
// whose leading frame coalesces into a pooled mid buffer, then a continuation
// frame carrying invalid UTF-8. The reject fires with the pooled reassembly
// buffer still held, and must return it to the pool instead of leaking it
func TestUTF8RejectAfterPoolingReleasesMsgRefs(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 1 << 20}
	p := NewParser(cfg)

	// All-ASCII leading frame > peakBufThreshold: valid (incomplete) UTF-8 that
	// forces reassembly into a pooled mid buffer
	lead := mc(false, opText, bytes.Repeat([]byte{0x41}, 70<<10)).encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.midRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled mid buffer")
	}

	before := pool.MidRetainedBytes()
	cont := mc(true, opCont, []byte{0xff}).encode()
	_, err := p.Parse(cont, &recSink{})
	if err == nil {
		t.Fatalf("continuation frame: want UTF-8 reject, got nil")
	}
	if !isStatus(err, StatusInvalidPayload) {
		t.Fatalf("want StatusInvalidPayload reject, got %v", err)
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the reassembly buffer returned", before, after)
	}
}

// TestHeaderRejectMidFragmentReleasesMsgRefs opens a fragmented message that
// latches a pooled mid buffer, then feeds a header that fails validation (a new
// data frame where a continuation is required). The pooled buffer must be
// released even though the reject happens in header validation, not in the
// message consumer
func TestHeaderRejectMidFragmentReleasesMsgRefs(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 1 << 20}
	p := NewParser(cfg)

	lead := mc(false, opText, bytes.Repeat([]byte{0x41}, 70<<10)).encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.midRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled mid buffer")
	}

	before := pool.MidRetainedBytes()
	// A fresh data frame while a fragment is open violates continuation ordering
	bad := mc(true, opText, []byte("x")).encode()
	_, err := p.Parse(bad, &recSink{})
	if err == nil {
		t.Fatalf("bad frame: want header-validation reject, got nil")
	}
	if !isStatus(err, StatusProtocolError) {
		t.Fatalf("want StatusProtocolError reject, got %v", err)
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the reassembly buffer returned", before, after)
	}
}

// TestHeaderRejectMidCompressedFragmentReleasesCompRef is the compressed-message
// analogue: a fragmented deflate message holds a pooled compressed buffer when a
// header violation (RSV2 set) trips. The compressed buffer must be released
func TestHeaderRejectMidCompressedFragmentReleasesCompRef(t *testing.T) {
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: 1 << 20}
	p := NewParser(cfg)
	p.compHint = pool.MinMid

	lead := wireFrame{fin: false, opcode: opBinary, rsv1: true, masked: true, payload: bytes.Repeat([]byte{0x41}, 100<<10)}.encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.compRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled compressed buffer")
	}

	before := pool.MidRetainedBytes()
	bad := wireFrame{fin: true, opcode: opCont, rsv2: true, masked: true, payload: []byte("x")}.encode()
	_, err := p.Parse(bad, &recSink{})
	if err == nil {
		t.Fatalf("bad frame: want header-validation reject, got nil")
	}
	if !isStatus(err, StatusProtocolError) {
		t.Fatalf("want StatusProtocolError reject, got %v", err)
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the compressed buffer returned", before, after)
	}
}

// TestCloseMidFragmentReleasesMsgRefs interleaves a Close frame into an open
// fragmented message. The connection ends without the message ever completing,
// so its pooled reassembly buffer must be returned rather than leaked
func TestCloseMidFragmentReleasesMsgRefs(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 1 << 20}
	p := NewParser(cfg)

	lead := mc(false, opText, bytes.Repeat([]byte{0x41}, 70<<10)).encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.midRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled mid buffer")
	}

	before := pool.MidRetainedBytes()
	// 0x03e8 == 1000 (normal closure)
	cl := mc(true, opClose, []byte{0x03, 0xe8}).encode()
	_, err := p.Parse(cl, &recSink{})
	var ce *CloseError
	if !errors.As(err, &ce) {
		t.Fatalf("want CloseError, got %v", err)
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the reassembly buffer returned", before, after)
	}
}
