package proto

import (
	"bytes"
	"math"
	"testing"

	"github.com/null-enjoyer/maws/internal/pool"
)

// assertNoHeldRefs fails if the parser still holds any per-message pooled buffer
// ref after a fatal reject, which would leak the buffer from its pool
func assertNoHeldRefs(t *testing.T, p *Parser) {
	t.Helper()
	if p.midRef != nil {
		t.Errorf("midRef still held after reject, want released")
	}
	if p.bigRef != nil {
		t.Errorf("bigRef still held after reject, want released")
	}
	if p.compRef != nil {
		t.Errorf("compRef still held after reject, want released")
	}
}

// TestReadLimitRejectReleasesMsgRefs drives a fragmented uncompressed message
// whose leading frame coalesces into a pooled mid buffer (midRef), then a
// continuation frame that trips the read-limit reject. The reject must return the
// mid buffer to its pool instead of leaking it
func TestReadLimitRejectReleasesMsgRefs(t *testing.T) {
	cfg := Config{IsServer: true, ReadLimit: 256 << 10}
	p := NewParser(cfg)

	// Leading frame > peakBufThreshold forces reassembly into a pooled mid buffer
	lead := mc(false, opBinary, bytes.Repeat([]byte{0x41}, 70<<10)).encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.midRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled mid buffer")
	}

	// midRef is checked out here, so it is not counted as retained yet
	before := pool.MidRetainedBytes()
	// Continuation pushes the cumulative size past the read limit
	cont := mc(true, opCont, bytes.Repeat([]byte{0x42}, 190<<10)).encode()
	_, err := p.Parse(cont, &recSink{})
	if err == nil {
		t.Fatalf("continuation frame: want read-limit reject, got nil")
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the reassembly buffer returned", before, after)
	}
}

// TestReadLimitRejectReleasesCompRef drives a fragmented compressed message whose
// leading frame borrows a pooled compressed buffer (compRef), then a continuation
// frame that trips the read-limit reject. The reject must return compRef instead
// of leaking it
func TestReadLimitRejectReleasesCompRef(t *testing.T) {
	cfg := Config{IsServer: true, Deflate: true, ReadLimit: 150 << 10, CompressedReadLimit: 150 << 10}
	p := NewParser(cfg)
	// Seed the compressed-size hint so the leading fragmented frame borrows a
	// pooled compBuf (real traffic seeds this from a prior compressed message)
	p.compHint = pool.MinMid

	// Filler need not inflate: the message is rejected before FIN, so it is never
	// decompressed. Keep the leading frame within compRef's capacity so compBuf
	// stays backed by the pooled buffer
	lead := wireFrame{fin: false, opcode: opBinary, rsv1: true, masked: true, payload: bytes.Repeat([]byte{0x41}, 100<<10)}.encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.compRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled compressed buffer")
	}

	before := pool.MidRetainedBytes()
	cont := mc(true, opCont, bytes.Repeat([]byte{0x42}, 60<<10)).encode()
	_, err := p.Parse(cont, &recSink{})
	if err == nil {
		t.Fatalf("continuation frame: want read-limit reject, got nil")
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the compressed buffer returned", before, after)
	}
}

// TestReadLimitOverflowRejectReleasesMsgRefs covers the other continuation reject
// path: a length that would overflow the cumulative read counter. It too must
// release the in-flight message's pooled buffer
func TestReadLimitOverflowRejectReleasesMsgRefs(t *testing.T) {
	cfg := Config{IsServer: true} // ReadLimit 0: only the overflow guard can fire
	p := NewParser(cfg)

	lead := mc(false, opBinary, bytes.Repeat([]byte{0x41}, 70<<10)).encode()
	if _, err := p.Parse(lead, &recSink{}); err != nil {
		t.Fatalf("lead frame: %v", err)
	}
	if p.midRef == nil {
		t.Fatalf("setup: leading frame did not acquire a pooled mid buffer")
	}
	// Force the cumulative counter to the edge so any continuation length overflows
	p.msgCount = math.MaxInt64 - 1

	before := pool.MidRetainedBytes()
	cont := mc(true, opCont, bytes.Repeat([]byte{0x42}, 8)).encode()
	_, err := p.Parse(cont, &recSink{})
	if err == nil {
		t.Fatalf("continuation frame: want overflow reject, got nil")
	}
	assertNoHeldRefs(t, p)
	if after := pool.MidRetainedBytes(); after <= before {
		t.Errorf("mid pool retained bytes %d -> %d, want the reassembly buffer returned", before, after)
	}
}
