package proto

import (
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/pool"
)

func TestCloseReleasesIncompleteMessages(t *testing.T) {
	for _, size := range []int{1024, 256 << 10, 4 << 20} {
		p := NewParser(Config{IsServer: true})
		wire := mc(false, opBinary, make([]byte, size)).encode()
		sink := &recSink{}
		if _, err := p.Parse(wire, sink); err != nil {
			t.Fatal(err)
		}
		if cap(p.msgBuf) < size {
			t.Fatal("missing partial payload")
		}
		p.Close()
		p.Close()
		if p.msgBuf != nil || p.midRef != nil || p.bigRef != nil || p.InMessage() {
			t.Fatal("close retained partial message")
		}
		if n, err := p.Parse(nil, sink); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("closed Parse: %d %v", n, err)
		}
	}
}

func TestCloseReleasesCompressionBuffers(t *testing.T) {
	p := NewParser(Config{IsServer: true, Deflate: true})
	sink := &recSink{}
	complete := mc(true, opBinary, deflateBody(make([]byte, 1024)))
	complete.rsv1 = true
	if _, err := p.Parse(complete.encode(), sink); err != nil {
		t.Fatal(err)
	}
	if p.inflatedRef != nil || p.compRef != nil || p.compBuf != nil {
		t.Fatal("compression storage kept after delivery")
	}
	partial := mc(false, opBinary, make([]byte, pool.MinMid))
	partial.rsv1 = true
	if _, err := p.Parse(partial.encode(), sink); err != nil {
		t.Fatal(err)
	}
	if cap(p.compBuf) == 0 {
		t.Fatal("missing compressed accumulator")
	}
	p.Close()
	p.Close()
	if p.compRef != nil || p.inflatedRef != nil || p.compBuf != nil {
		t.Fatal("close retained compression storage")
	}
}
