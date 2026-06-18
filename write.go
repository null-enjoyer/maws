package ws

import (
	"errors"
	"io"

	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/pool"
)

// Write-path sentinel errors.
var (
	// errBadMessageType: a write method was given a value that is not Text or
	// Binary (control frames are not writable through the public surface).
	errBadMessageType = errors.New("ws: bad message type")
	// errWriteClosed: a message writer handle was used after it was closed or
	// superseded by a newer writer.
	errWriteClosed = errors.New("ws: writer closed")
)

// writevThreshold is the payload boundary (32 KiB) that splits the two server
// framing strategies. BELOW it a data frame is
// coalesced into a single buffer (the per-conn wscratch when it also fits, else a
// pooled buffer) and emitted in one transport write — the proven small/mid path,
// additionally gated on MaxHeaderSize+len(data) fitting wscratch so in practice
// only payloads far below this bound use the scratch. AT OR ABOVE it a server
// data frame is emitted zero-copy as [header][payload] via scatter-gather writev
// (Item 5), eliminating the reassembly→framing payload copy and the fresh >1 MiB
// framing allocation. Every message this large already pays a reassembly copy, so
// removing the framing copy is pure win; smaller messages keep the coalesced path.
const writevThreshold = 32 << 10

// frameWriter is the seam for zero-copy server framing (Item 5): an implementer
// writes one framed message from TWO source buffers — the header and the payload —
// without first coalescing them into a single heap buffer, so a large server echo
// avoids the reassembly→framing payload copy and the per-message framing alloc.
//
// It is implemented ONLY by the epoll Engine's engineNetConn (engine_linux.go).
// The blocking Conn's real net.Conn, the non-Linux Engine fallback's *Conn (a real
// net.Conn), and the alloc-test in-memory conn do NOT implement it, so those paths
// stay on the pooled single-buffer framing path — keeping two of the three Autobahn
// runtimes and the WriteMessage=0 alloc assert byte-identical.
type frameWriter interface {
	writeFrame(header, payload []byte) (int, error)
}

// dataOpcode maps a public message type to its wire opcode. Only the two data
// opcodes are writable; ping/pong/close are sent internally (auto-pong, Ping,
// Close), never through WriteMessage/NextWriter.
func dataOpcode(typ MessageType) (frame.Opcode, error) {
	switch typ {
	case Text:
		return frame.OpText, nil
	case Binary:
		return frame.OpBinary, nil
	}
	return 0, errBadMessageType
}

// encodeHeaderInto encodes h so the header ends exactly at offset MaxHeaderSize
// of buf, leaving header and payload (staged from MaxHeaderSize on) contiguous.
// It returns the start offset of the encoded header. The scratch array never
// escapes (EncodeHeader does not retain it), so this is allocation-free.
func encodeHeaderInto(buf []byte, h frame.Header) (int, error) {
	var hdr [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hdr[:], h)
	if err != nil {
		return 0, err
	}
	start := frame.MaxHeaderSize - n
	copy(buf[start:frame.MaxHeaderSize], hdr[:n])
	return start, nil
}

// WriteMessage sends data as a single complete message of the given type. It
// uses single-buffer framing: one pooled buffer sized payload+MaxHeaderSize
// holds the header in front of the payload, emitted in one transport write — no
// fragmentation regardless of size. A server does not mask; a client masks in
// place. Concurrent writers serialize; an open NextWriter is finalized first.
//
// When permessage-deflate is negotiated and write compression is enabled, a
// non-empty text/binary message is deflated (no context takeover) and emitted as
// a single RSV1=1 frame (RFC 7692 §7.2.3.1); an empty message stays uncompressed.
//
// data is NEITHER modified NOR retained after WriteMessage returns: a client
// masks a copy, never the caller's slice, and compression reads into conn-owned
// scratch. The caller may reuse or mutate data immediately on return.
func (c *Conn) WriteMessage(typ MessageType, data []byte) error {
	op, err := dataOpcode(typ)
	if err != nil {
		return err
	}
	c.lock()
	defer c.unlock()
	if err := c.closeOpenWriterLocked(); err != nil {
		return err
	}
	if err := c.checkWritable(); err != nil {
		return err
	}
	rsv1 := false
	// The scatter-gather decision keys on the UNCOMPRESSED length: a big message
	// whose deflated body happens to land below writevThreshold (e.g. 64 KiB → ~22
	// KiB) is still "large" and should skip the framing copy. Captured before data
	// is reassigned to the compressed slice below.
	rawLen := len(data)
	if c.shouldCompressData(op, len(data)) {
		comp, cerr := c.compress(data)
		if cerr != nil {
			return cerr
		}
		data = comp
		rsv1 = true
	}
	err = c.writeDataFrameLocked(op, data, rsv1, rawLen)
	if rsv1 {
		// Recycle the per-message compression scratch. When it was pre-sized from the
		// mid pool (≥128 KiB message) return it to the shared free-list — the write
		// has fully drained the body or COPIED its unsent tail into the engine queue,
		// so no pooled bytes outlive this point, and an idle conn pins 0 mid bytes.
		// Otherwise fall back to the per-conn shrinkPeakComp retain path (a
		// sub-threshold buffer is kept for allocation-free reuse; M3).
		if c.writeCompRef != nil {
			pool.PutMid(c.writeCompRef)
			c.writeCompRef = nil
			c.writeCompBuf = nil
		} else {
			c.writeCompBuf = shrinkPeakComp(c.writeCompBuf)
		}
	}
	return err
}

// writeDataFrameLocked emits one complete (FIN) data frame carrying data with the
// given opcode and RSV1 bit, framed through a single pooled buffer (header in
// front of the payload) in one transport write — no fragmentation regardless of
// size. A server does not mask; a client masks a copy in the pooled buffer, never
// the caller's slice. Callers hold mu.
//
// rawLen is the UNCOMPRESSED payload length and drives the scatter-gather choice
// (== len(data) for an uncompressed frame; the pre-deflate body length for an
// RSV1 frame). Keying on it means a large compressed message whose deflated body
// dips below writevThreshold still takes the zero-copy writeFrame path, skipping
// the second copy of the already-staged compressed bytes (they live in the stable
// conn-owned writeCompBuf, valid until the next compress() under mu).
func (c *Conn) writeDataFrameLocked(op frame.Opcode, data []byte, rsv1 bool, rawLen int) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, RSV1: rsv1, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}

	// Zero-copy server framing (Item 5): a server data frame whose UNCOMPRESSED body
	// is at or above the writev threshold is emitted as [header][payload] via the
	// engine's scatter-gather writeFrame, skipping the framing buffer entirely — no
	// reassembly→framing copy of the payload, no fresh >1 MiB framing allocation. For
	// a compressed (RSV1) frame this also drops the SECOND copy of the deflated body:
	// it already sits in the stable conn-owned writeCompBuf, so writeFrame reads it
	// directly instead of pool.Get+copy. A server never masks, so data is only READ
	// here and is neither modified nor retained (any partial-write tail is COPIED into
	// the engine queue, so the next compress() reusing writeCompBuf is safe). Only the
	// Engine's engineNetConn implements frameWriter; every other conn (the blocking
	// real net.Conn, the non-Linux fallback, the alloc-test in-memory conn) falls
	// through to the proven pooled single-buffer path, keeping those byte-identical.
	if c.isServer && rawLen >= writevThreshold {
		if fw, ok := c.conn.(frameWriter); ok {
			// Encode the header into the per-conn wscratch (held under mu, idle on this
			// path since wscratch only frames sub-threshold payloads). wscratch is a
			// Conn field — already heap-backed — so handing a slice of it to the
			// frameWriter interface costs no allocation, unlike a stack array which the
			// interface call would force to escape.
			hn, err := frame.EncodeHeader(c.wscratch[:frame.MaxHeaderSize], h)
			if err != nil {
				return err
			}
			if _, werr := fw.writeFrame(c.wscratch[:hn], data); werr != nil {
				c.writeErr = werr
				return werr
			}
			return nil
		}
	}

	// Small-frame fast path: a tiny message frames into the per-conn wscratch
	// buffer, skipping the sync.Pool Get/Put pair (a pure CPU win — the pool is
	// already 0-alloc). The < writevThreshold guard keeps the boundary aligned with
	// the writev path; combined with len(wscratch) it is only reachable for payloads
	// that fit MaxHeaderSize+len(data) in wscratch.
	var buf []byte
	if need := frame.MaxHeaderSize + len(data); need <= len(c.wscratch) && len(data) < writevThreshold {
		buf = c.wscratch[:]
	} else {
		bufp := pool.Get(need)
		defer pool.Put(bufp)
		buf = *bufp
	}

	hn, err := frame.EncodeHeader(buf[:frame.MaxHeaderSize], h)
	if err != nil {
		return err
	}
	copy(buf[hn:], data)
	if !c.isServer {
		frame.Mask(h.MaskKey, 0, buf[hn:hn+len(data)])
	}
	return c.write(buf[:hn+len(data)])
}

// NextWriter returns a streaming writer for one message of the given type. The
// writer's Close flushes the final frame. There is at most one open writer per
// connection; opening a new one (or calling WriteMessage) finalizes a still-open
// previous writer as a complete message. The message is fragmented at the write
// buffer's payload capacity (WriteBufferSize), so an arbitrarily large message
// streams out without being buffered whole.
//
// Bytes passed to the returned writer's Write are NEITHER modified NOR retained
// after that Write call returns (a client masks a copy; compression copies into
// conn-owned scratch), so the caller may reuse its buffer immediately.
func (c *Conn) NextWriter(typ MessageType) (io.WriteCloser, error) {
	op, err := dataOpcode(typ)
	if err != nil {
		return nil, err
	}
	c.lock()
	defer c.unlock()
	if err := c.closeOpenWriterLocked(); err != nil {
		return nil, err
	}
	if err := c.checkWritable(); err != nil {
		return nil, err
	}
	c.writerGen++
	c.writerOpen = true
	c.writerOp = op
	c.writerPos = 0
	// permessage-deflate (RFC 7692): when compression is negotiated+enabled and
	// this is a data message, the writer ACCUMULATES the whole body (deflate is
	// per-message, so it cannot frame incrementally) into writerCompBuf and
	// compresses it once at Close. The uncompressed path keeps its per-fragment
	// staging buffer instead.
	c.writerCompress = c.writeDeflate && c.enableWriteCompression && (op == frame.OpText || op == frame.OpBinary)
	if c.writerCompress {
		c.writerCompBuf = c.writerCompBuf[:0]
	} else if c.writeBuf == nil {
		// Lazily allocate the per-fragment staging buffer; a connection that only
		// ever calls WriteMessage (or compresses) never pays for it.
		c.writeBuf = make([]byte, frame.MaxHeaderSize+c.writeBufferSize)
	}
	return &messageWriter{c: c, gen: c.writerGen}, nil
}

// Ping sends a ping control frame carrying data (≤125 bytes; longer data yields
// ErrControlTooLong without sending). Incoming pings are answered automatically
// on the read path; this is for application-initiated keepalives. Pongs from the
// peer are ignored. data is neither modified nor retained after return.
func (c *Conn) Ping(data []byte) error {
	return c.writeControl(frame.OpPing, data)
}

// closeOpenWriterLocked finalizes a still-open message writer (flushing its
// staged bytes as the message's final frame) so a new writer or WriteMessage
// starts cleanly. Callers must hold mu.
func (c *Conn) closeOpenWriterLocked() error {
	if !c.writerOpen {
		return nil
	}
	c.writerOpen = false
	return c.finishWriterLocked()
}

// finishWriterLocked emits the open message writer's final bytes: the staged
// final frame on the uncompressed path, or — for a negotiated compressed data
// writer — the deflated accumulated body as one RSV1=1 frame (RFC 7692 §7.2.3.1).
// Callers hold mu and have already set writerOpen=false.
func (c *Conn) finishWriterLocked() error {
	if c.writerCompress {
		c.writerCompress = false
		err := c.flushCompressedMessageLocked()
		// Release the message-body accumulation buffer if it grew oversized (M3):
		// a streamed multi-MB compressed message must not pin its peak body buffer
		// for the conn's lifetime. writerCompBuf holds the UNCOMPRESSED body (≤64KiB
		// for a 64KiB message → exactly 65536, retained by the plain bound), so it
		// keeps the 64KiB shrinkPeak, not the raised compressed bound.
		c.writerCompBuf = shrinkPeak(c.writerCompBuf)
		return err
	}
	return c.flushWriterFrameLocked(true)
}

// flushCompressedMessageLocked compresses the writer's accumulated message body
// (writerCompBuf) and puts it on the wire as one frame: a non-empty body becomes
// a single RSV1=1 deflated frame (no context takeover); an empty body goes out
// uncompressed (RSV1=0), the compression threshold floor. The opcode is the
// writer's data opcode (writerOp is never advanced to continuation on this path,
// since Write accumulates instead of flushing fragments). Callers hold mu.
func (c *Conn) flushCompressedMessageLocked() error {
	body := c.writerCompBuf
	if len(body) == 0 {
		return c.writeDataFrameLocked(c.writerOp, nil, false, 0)
	}
	comp, err := c.compress(body)
	if err != nil {
		return err
	}
	werr := c.writeDataFrameLocked(c.writerOp, comp, true, len(body))
	// Recycle the compression-output scratch: return a mid-pool buffer to the shared
	// free-list (the write drained/copied the body, so nothing pooled outlives this),
	// else fall back to the per-conn shrinkPeakComp retain path (M3).
	if c.writeCompRef != nil {
		pool.PutMid(c.writeCompRef)
		c.writeCompRef = nil
		c.writeCompBuf = nil
	} else {
		c.writeCompBuf = shrinkPeakComp(c.writeCompBuf)
	}
	return werr
}

// flushWriterFrameLocked puts the staged writer payload on the wire as one
// frame; final selects FIN. After the first frame the message opcode becomes
// continuation (RFC 6455 §5.4). A server does not mask; a client masks the
// staged payload in place. Callers must hold mu.
func (c *Conn) flushWriterFrameLocked(final bool) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: final, Opcode: c.writerOp, Length: int64(c.writerPos)}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
		frame.Mask(h.MaskKey, 0, c.writeBuf[frame.MaxHeaderSize:frame.MaxHeaderSize+c.writerPos])
	}
	start, err := encodeHeaderInto(c.writeBuf, h)
	if err != nil {
		return err
	}
	if err := c.write(c.writeBuf[start : frame.MaxHeaderSize+c.writerPos]); err != nil {
		return err
	}
	c.writerOp = frame.OpContinuation
	c.writerPos = 0
	return nil
}

// messageWriter is the per-message handle returned by NextWriter. It carries the
// generation it was opened for; once the message is finalized (by Close, or by a
// newer writer / WriteMessage) the handle permanently errors.
type messageWriter struct {
	c   *Conn
	gen uint64
}

// valid reports whether this handle still owns the connection's writer state.
// Callers must hold mu.
func (w *messageWriter) valid() bool {
	return w.c.writerOpen && w.gen == w.c.writerGen
}

// Write stages p into the writer's buffer, flushing a non-final fragment of
// exactly the payload capacity whenever the buffer fills with more to write
// (RFC 6455 §5.4). The whole call runs under the write lock, so the staged bytes
// and any fragment flushes are atomic against other writers; a control frame can
// still interleave between separate Write calls. p is neither modified nor
// retained after Write returns, so the caller may reuse it immediately.
func (w *messageWriter) Write(p []byte) (int, error) {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return 0, errWriteClosed
	}
	if c.writerCompress {
		// permessage-deflate (RFC 7692): deflate is per-message, so the body
		// cannot be framed incrementally. Accumulate the whole message into the
		// conn-owned writerCompBuf (reset in NextWriter, reused across messages)
		// and compress+emit it as one RSV1=1 frame at Close. No fragment is put on
		// the wire here, so writerPos/writeBuf stay untouched on this path.
		c.writerCompBuf = append(c.writerCompBuf, p...)
		return len(p), nil
	}
	total := len(p)
	for {
		n := copy(c.writeBuf[frame.MaxHeaderSize+c.writerPos:], p)
		c.writerPos += n
		p = p[n:]
		if len(p) == 0 {
			return total, nil
		}
		if err := c.flushWriterFrameLocked(false); err != nil {
			return total - len(p), err
		}
	}
}

// Close flushes the message's final frame (or, for a compressed writer, the
// deflated accumulated body as one RSV1=1 frame). Writes after Close error.
func (w *messageWriter) Close() error {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return errWriteClosed
	}
	c.writerOpen = false
	return c.finishWriterLocked()
}
