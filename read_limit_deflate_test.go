package maws

import (
	"bufio"
	"bytes"
	"errors"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/proto"
)

// deflateFrame builds a masked, single-frame compressed data frame carrying the
// deflated form of src
func deflateFrame(t *testing.T, op byte, src []byte) []byte {
	t.Helper()
	comp, err := pmd.PoolFor(nil).Compress(nil, src, defaultCompressionLevel)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	return df{fin: true, rsv1: true, opcode: op, masked: true, payload: comp}.bytes()
}

// pullReadOnce drives the blocking pull reader over a compression-enabled conn
func pullReadOnce(t *testing.T, wire []byte, limit int64) (MessageType, []byte, error) {
	t.Helper()
	tr := &replayConn{rd: bytes.NewReader(wire)}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{maxMessageSize: limit, compression: true})
	return c.ReadMessage()
}

// pushReadOnce drives the push parser over the same wire bytes
func pushReadOnce(wire []byte, limit int64) ([]diffMsg, error) {
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: true, ReadLimit: limit})
	s := &recSink{}
	_, err := p.Parse(append([]byte(nil), wire...), s)
	return s.messages, err
}

// TestReadLimitDeflateAtLimitAccepted pins both runtimes to accept a
// permessage-deflate message whose decompressed size is exactly the read limit
// even though its compressed wire size runs a few bytes over: the limit bounds
// the decompressed message the caller receives, not the compressed input
func TestReadLimitDeflateAtLimitAccepted(t *testing.T) {
	const limit = 100 << 10
	src := incompressible(limit)

	comp, err := pmd.PoolFor(nil).Compress(nil, src, defaultCompressionLevel)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	// The fix only matters when the compressed wire size actually exceeds the limit
	if len(comp) <= limit {
		t.Fatalf("payload compressed to %d <= limit %d; test would not exercise the wire-size bound", len(comp), limit)
	}
	if int64(len(comp)) > deflateWireBound(limit) {
		t.Fatalf("compressed size %d exceeds deflateWireBound %d; bound too tight", len(comp), deflateWireBound(limit))
	}
	wire := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes()

	// Pull runtime
	mt, data, err := pullReadOnce(t, wire, limit)
	if err != nil {
		t.Fatalf("pull: at-limit incompressible message rejected: %v", err)
	}
	if mt != Binary || !bytes.Equal(data, src) {
		t.Fatalf("pull: got mt=%d len=%d, want Binary len=%d matching src", mt, len(data), len(src))
	}

	// Push runtime
	msgs, err := pushReadOnce(wire, limit)
	if err != nil {
		t.Fatalf("push: at-limit incompressible message rejected: %v", err)
	}
	if len(msgs) != 1 || msgs[0].mt != Binary || !bytes.Equal(msgs[0].data, src) {
		t.Fatalf("push: got %d msgs, want 1 Binary of len %d", len(msgs), len(src))
	}
}

// TestReadLimitDeflateOverLimitRejected pins both runtimes to still reject a
// message that genuinely exceeds the limit, whether the compressed input itself
// runs past the wire bound (incompressible) or a small input inflates past the
// cap (compressible). The decompressed-size cap must stay intact
func TestReadLimitDeflateOverLimitRejected(t *testing.T) {
	const limit = 100 << 10

	t.Run("incompressible-over-wire-bound", func(t *testing.T) {
		src := incompressible(limit + (64 << 10))
		wire := deflateFrame(t, byte(frame.OpBinary), src)

		if _, _, err := pullReadOnce(t, wire, limit); !errors.Is(err, errReadLimit) {
			t.Fatalf("pull: want errReadLimit, got %v", err)
		}
		msgs, err := pushReadOnce(wire, limit)
		if err == nil || !isProtoStatus(err, proto.StatusMessageTooBig) || len(msgs) != 0 {
			t.Fatalf("push: want StatusMessageTooBig reject, got msgs=%d err=%v", len(msgs), err)
		}
	})

	t.Run("compressible-over-decompress-cap", func(t *testing.T) {
		// A run of zeros compresses tiny but inflates past the limit, so it clears
		// the wire bound and must be caught by the decompressed-size cap
		src := make([]byte, limit+1)
		wire := deflateFrame(t, byte(frame.OpBinary), src)

		if _, _, err := pullReadOnce(t, wire, limit); !errors.Is(err, errReadLimit) {
			t.Fatalf("pull: want errReadLimit, got %v", err)
		}
		msgs, err := pushReadOnce(wire, limit)
		if err == nil || !isProtoStatus(err, proto.StatusMessageTooBig) || len(msgs) != 0 {
			t.Fatalf("push: want StatusMessageTooBig reject, got msgs=%d err=%v", len(msgs), err)
		}
	})
}

func isProtoStatus(err error, want proto.Status) bool {
	var pe *proto.ProtocolError
	return errors.As(err, &pe) && pe.Status == want
}
