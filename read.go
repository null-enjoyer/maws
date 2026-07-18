package maws

import (
	"encoding/binary"
	"errors"
	"io"
	"math"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

const (
	frameFINBit   byte = 0x80 // FIN flag, high bit of byte 0
	frameMaskBit  byte = 0x80 // MASK flag, high bit of byte 1
	frameLen7Bits byte = 0x7f // 7-bit payload length field, low 7 bits of byte 1
)

var (
	errReadLimit     = errors.New("ws: read limit exceeded")
	errInvalidUTF8   = errors.New("ws: invalid UTF-8 in text message")
	errUnexpectedEOF = errors.New("ws: unexpected EOF")
	errEngineRead    = errors.New("ws: read methods are unavailable on an Engine connection; the Engine delivers messages to Handler.Handle")
)

type protocolError struct{ msg string }

func (e *protocolError) Error() string { return "ws: protocol error: " + e.msg }

// mapReadErr reports io.EOF and io.ErrUnexpectedEOF (stream ended mid-frame) as
// errUnexpectedEOF; any other error is returned unchanged
func mapReadErr(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errUnexpectedEOF
	}
	return err
}

// fatalReadError records err as the connection's permanent read error if none is
// set yet and returns the stored error, preserving the first failure
func (c *Conn) fatalReadError(err error) error {
	if c.readErr == nil {
		c.readErr = err
	}
	return c.readErr
}

// failProtocol sends a Close (StatusProtocolError) and records a protocolError as
// fatal. The Close write error is ignored: the connection is already failing
func (c *Conn) failProtocol(reason string) error {
	_ = c.writeControl(frame.OpClose, formatClose(StatusProtocolError, reason))
	return c.fatalReadError(&protocolError{msg: reason})
}

// advanceFrame reads and validates the next frame header and points the read
// state at that frame's payload. Control frames are handled inline and do not
// disturb the in-progress data message
func (c *Conn) advanceFrame() error {
	if _, err := io.ReadFull(c.br, c.readHeaderBuf[:2]); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	b0, b1 := c.readHeaderBuf[0], c.readHeaderBuf[1]

	op := frame.Opcode(b0 & 0x0f)
	// RSV1 = deflate "compressed" flag, valid only on a message's first data frame; RSV2/RSV3 never valid
	rsv1OK := c.readDeflate && c.readMsgType == 0 && (op == frame.OpText || op == frame.OpBinary)
	if b0&(frame.RSV2Bit|frame.RSV3Bit) != 0 || (b0&frame.RSV1Bit != 0 && !rsv1OK) {
		return c.failProtocol("RSV bit set without negotiated extension")
	}
	masked := b1&frameMaskBit != 0
	// readMsgType is non-zero exactly while a data message is in progress
	switch {
	case op.IsReserved():
		return c.failProtocol("reserved opcode")
	case op.IsControl():
		if b0&frameFINBit == 0 {
			return c.failProtocol("fragmented control frame")
		}
		if b1&frameLen7Bits > frame.MaxControlPayload {
			return c.failProtocol("control frame payload too long")
		}
	case op == frame.OpContinuation:
		if c.readMsgType == 0 {
			return c.failProtocol("unexpected continuation frame")
		}
	default:
		if c.readMsgType != 0 {
			return c.failProtocol("expected continuation frame")
		}
	}
	// Clients must mask every frame; servers must never mask
	if masked != c.isServer {
		if c.isServer {
			return c.failProtocol("unmasked frame from client")
		}
		return c.failProtocol("masked frame from server")
	}

	hdrEnd := frame.HeaderSize(b0, b1)
	if hdrEnd > 2 {
		if _, err := io.ReadFull(c.br, c.readHeaderBuf[2:hdrEnd]); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
	}
	h, _, err := frame.DecodeHeader(c.readHeaderBuf[:hdrEnd])
	if err != nil {
		return c.failProtocol("invalid frame length encoding")
	}

	if h.Opcode.IsControl() {
		return c.handleControl(h)
	}

	if h.Opcode == frame.OpContinuation {
		if h.Length > math.MaxInt64-c.readMsgCount {
			_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
			return c.fatalReadError(errReadLimit)
		}
		c.readMsgCount += h.Length
	} else {
		// Leading data frame: reset per-message state, latch type and RSV1
		c.readMsgCount = h.Length
		c.readCompressed = h.RSV1
		if h.Opcode == frame.OpText {
			c.readMsgType = Text
			c.readUTF8.Reset()
		} else {
			c.readMsgType = Binary
		}
	}
	// The read limit bounds the decompressed message the caller receives. An
	// uncompressed message is already that size, so reject at exactly the limit. A
	// compressed message's readMsgCount is the still-compressed wire size, which for
	// incompressible data (deflate stored blocks) sits just above the decompressed
	// size, so bound it by deflateWireBound; an at-limit incompressible message is
	// then not rejected on wire size alone. The decompressed size stays capped by
	// decompressCap/pmd.Decompress
	if limit := c.readLimit.Load(); limit > 0 {
		bound := limit
		if c.readCompressed {
			bound = deflateWireBound(limit)
		}
		if c.readMsgCount > bound {
			_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
			return c.fatalReadError(errReadLimit)
		}
	}
	c.readFinal = h.FIN
	c.readRemaining = h.Length
	c.readMasked = h.Masked
	c.readMaskKey = h.MaskKey
	c.readMaskPos = 0
	return nil
}

// handleControl reads a control frame's payload and acts on it: Ping is answered
// with an echoing Pong, Pong is ignored, Close is routed to handleClose
func (c *Conn) handleControl(h frame.Header) error {
	payload := c.readControlBuf[:h.Length]
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	if h.Masked {
		frame.Mask(h.MaskKey, 0, payload)
	}
	switch h.Opcode {
	case frame.OpPing:
		_ = c.writeControl(frame.OpPong, payload)
		return nil
	case frame.OpPong:
		return nil
	default:
		return c.handleClose(payload)
	}
}

// handleClose validates a received Close frame, completes the closing handshake,
// and records a closeError as fatal. A malformed length, invalid close code, or
// non-UTF-8 reason is a protocol violation; otherwise it echoes a Close (unless
// one was already sent)
func (c *Conn) handleClose(payload []byte) error {
	code, reason, perr := frame.ParseClose(payload)
	if perr == frame.ErrClosePayloadLength {
		return c.failProtocol("invalid close frame payload length")
	}
	if len(payload) >= 2 {
		if cc := int(binary.BigEndian.Uint16(payload[:2])); !frame.IsValidReceivedCloseCode(cc) {
			return c.failProtocol("invalid close code")
		}
	}
	if perr == frame.ErrCloseReasonUTF8 {
		return c.failProtocol("invalid UTF-8 in close reason")
	}
	_ = c.writeControl(frame.OpClose, formatClose(StatusCode(code), ""))
	return c.fatalReadError(&closeError{code: StatusCode(code), reason: string(reason)})
}

// beginMessage positions the reader at the start of the next data message and
// returns its type, draining any unread bytes of the current message first. It
// bumps the reader generation (invalidating a prior NextReader reader) and clears
// decompression state. Fails with errEngineRead on Engine-managed connections
func (c *Conn) beginMessage() (MessageType, error) {
	if c.connRead == nil {
		return 0, errEngineRead
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	c.readerGen++
	// An abandoned uncompressed text message is still UTF-8 validated as it drains,
	// matching messageReader.Read
	validate := c.readMsgType == Text && !c.readCompressed
	// An abandoned compressed text message never touched by a read still has its
	// payload on the wire, and the raw-discard drain below cannot see the
	// decompressed bytes. Inflate and UTF-8 validate it here exactly as a read would.
	// readInflateDone is set only after a read already inflated and validated the
	// whole message, so that case falls through to the plain drain
	inflateValidate := c.readMsgType == Text && c.readCompressed && !c.readInflateDone
	c.readInflateDone = false
	// Recycle rather than drop: a message abandoned mid-drain still holds its
	// buffers, and clearing them here would restart the inflate growth ladder on
	// every message. shrinkPeak still refuses to pin an oversized one
	c.releaseInflated()
	c.readInflated = shrinkPeak(c.readInflated)
	c.readInflatedPos = 0
	if inflateValidate {
		// inflateMessage collects every frame, decompresses, and fails the connection
		// on invalid UTF-8 just as the read path does. On success the inflated bytes
		// are discarded through the same recycle a completed read uses
		out, err := c.inflateMessage()
		if err != nil {
			return 0, err
		}
		c.readInflated = out
		c.endInflated()
		c.readMsgType = 0
	}
	// Drain whatever remains of the previous, possibly fragmented, message
	for c.readMsgType != 0 {
		if c.readRemaining > 0 {
			if validate {
				if err := c.drainValidate(c.readRemaining); err != nil {
					return 0, err
				}
			} else if err := c.discard(c.readRemaining); err != nil {
				return 0, err
			}
			c.readRemaining = 0
		}
		if c.readFinal {
			if validate && !c.readUTF8.Done() {
				_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
				return 0, c.fatalReadError(errInvalidUTF8)
			}
			c.readMsgType = 0
			break
		}
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	// Clear only after the drain. The abandoned message's continuation frames are
	// bounded by advanceFrame off its own readCompressed, so a near-limit compressed
	// message drains under deflateWireBound rather than the tighter uncompressed
	// limit. The next message's leading data frame re-latches this flag
	c.readCompressed = false
	for c.readMsgType == 0 {
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	return c.readMsgType, nil
}

// discard skips n bytes of buffered input in <=1 GiB chunks so the int argument
// to bufio.Reader.Discard never overflows
func (c *Conn) discard(n int64) error {
	for n > 0 {
		chunk := n
		if chunk > 1<<30 {
			chunk = 1 << 30
		}
		if _, err := c.br.Discard(int(chunk)); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
		n -= chunk
	}
	return nil
}

// drainValidate reads and unmasks n payload bytes of an abandoned text message,
// feeding them through the UTF-8 validator so invalid input still fails the
// connection instead of being silently discarded
func (c *Conn) drainValidate(n int64) error {
	scratch := pool.Get(32 << 10)
	defer pool.Put(scratch)
	buf := *scratch
	for n > 0 {
		chunk := buf
		if int64(len(chunk)) > n {
			chunk = chunk[:n]
		}
		rn, err := c.br.Read(chunk)
		if rn > 0 {
			if c.readMasked {
				c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, chunk[:rn])
			}
			if !c.readUTF8.Feed(chunk[:rn]) {
				_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
				return c.fatalReadError(errInvalidUTF8)
			}
			n -= int64(rn)
		}
		if err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
	}
	return nil
}

// NextReader advances to the next data message and returns its type along with
// an io.Reader that streams that message's payload (unmasked, and decompressed
// when permessage-deflate is in use). The reader is valid only until the next
// call to NextReader or ReadMessage; a superseded reader returns io.EOF
//
// Any read error is terminal for the read side and is latched: a read that fails
// mid-frame - including a read deadline firing - leaves framing at an arbitrary
// offset that cannot be resumed, so the same error is returned by every later
// read. Use a read deadline only to bound the wait for a whole message, not to
// pause and retry a partial read
func (c *Conn) NextReader() (MessageType, io.Reader, error) {
	mt, err := c.beginMessage()
	if err != nil {
		return 0, nil, err
	}
	return mt, &messageReader{c: c, gen: c.readerGen}, nil
}

// messageReader streams the payload of a single inbound data message. Reads pull
// directly from the owning connection and are gated by gen so a reader left over
// from an earlier message goes inert
type messageReader struct {
	c   *Conn
	gen uint64 // must equal c.readerGen for reads to proceed
}

// Read implements io.Reader for one message, returning io.EOF at the message
// boundary (immediately if this reader has been superseded)
func (r *messageReader) Read(p []byte) (int, error) {
	c := r.c
	if r.gen != c.readerGen {
		return 0, io.EOF
	}
	if c.readMsgType == 0 {
		return 0, io.EOF
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readCompressed {
		return c.readInflatedRead(p)
	}
	for {
		if c.readRemaining == 0 {
			if c.readFinal {
				// A text message must end on a complete UTF-8 sequence boundary
				if c.readMsgType == Text && !c.readUTF8.Done() {
					_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
					return 0, c.fatalReadError(errInvalidUTF8)
				}
				c.readMsgType = 0
				return 0, io.EOF
			}
			if err := c.advanceFrame(); err != nil {
				return 0, err
			}
			continue
		}
		if len(p) == 0 {
			return 0, nil
		}
		// Never read past the current frame's payload into the next header
		if int64(len(p)) > c.readRemaining {
			p = p[:c.readRemaining]
		}
		n, err := c.br.Read(p)
		if n > 0 {
			if c.readMasked {
				// readMaskPos carries the rolling key offset across reads in the frame
				c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, p[:n])
			}
			c.readRemaining -= int64(n)
			if c.readMsgType == Text && !c.readUTF8.Feed(p[:n]) {
				_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
				return n, c.fatalReadError(errInvalidUTF8)
			}
		}
		if err != nil {
			return n, c.fatalReadError(mapReadErr(err))
		}
		return n, nil
	}
}

// WriteTo implements io.WriterTo for one message, draining the remaining payload
// into w without an intermediate copy buffer so io.Copy dispatches here instead
// of allocating its own 32 KiB scratch. A stale or finished reader reports
// (0, nil); buffered bytes are served from bufio's buffer, large frames stream
// through a pooled scratch
func (r *messageReader) WriteTo(w io.Writer) (int64, error) {
	c := r.c
	if r.gen != c.readerGen {
		return 0, nil
	}
	if c.readMsgType == 0 {
		return 0, nil
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readCompressed {
		return c.writeInflatedTo(w, r.gen)
	}
	// The direct-from-bufio path copies each chunk into this pooled scratch before
	// Discard+Write, so a re-entrant w.Write that refills bufio cannot corrupt a
	// slice still aliasing bufio's buffer. It is pooled, so drain stays 0-alloc
	scratch := pool.Get(32 << 10)
	defer pool.Put(scratch)
	var total int64
	for {
		// w.Write is user code and may re-enter the connection (NextReader),
		// superseding this reader mid-drain; re-check staleness every iteration
		if r.gen != c.readerGen {
			return total, nil
		}
		if c.readRemaining == 0 {
			if c.readFinal {
				// A text message must end on a complete UTF-8 sequence boundary
				if c.readMsgType == Text && !c.readUTF8.Done() {
					_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
					return total, c.fatalReadError(errInvalidUTF8)
				}
				c.readMsgType = 0
				return total, nil
			}
			if err := c.advanceFrame(); err != nil {
				return total, err
			}
			continue
		}
		if c.br.Buffered() == 0 && c.readRemaining >= int64(c.br.Size()) {
			// Large frame, empty buffer: bufio would bypass its buffer for a
			// same-size Read, so stream through the shared pooled scratch instead
			n, err := c.writeScratchTo(w, r.gen, scratch)
			total += n
			if err != nil {
				return total, err
			}
			continue
		}
		// Serve directly from bufio's buffer
		if c.br.Buffered() == 0 {
			if _, err := c.br.Peek(1); err != nil {
				return total, c.fatalReadError(mapReadErr(err))
			}
		}
		n := c.br.Buffered()
		// Never read past the current frame's payload into the next header
		if int64(n) > c.readRemaining {
			n = int(c.readRemaining)
		}
		// Bound by the scratch; a larger buffered window is served in later passes
		if n > len(*scratch) {
			n = len(*scratch)
		}
		chunk, _ := c.br.Peek(n)
		buf := (*scratch)[:n]
		copy(buf, chunk)
		nw, err := c.writeChunkTo(w, buf, n)
		total += int64(nw)
		if err != nil {
			return total, err
		}
	}
}

// writeScratchTo streams the current frame's payload into w through the caller's
// pooled scratch buffer while the bufio buffer stays empty and at least a
// buffer's worth of the frame remains. Each read is capped at readRemaining so it
// never swallows the next header; the loop also stops once gen goes stale
func (c *Conn) writeScratchTo(w io.Writer, gen uint64, scratch *[]byte) (int64, error) {
	var total int64
	for gen == c.readerGen && c.br.Buffered() == 0 && c.readRemaining >= int64(c.br.Size()) {
		buf := *scratch
		if int64(len(buf)) > c.readRemaining {
			buf = buf[:c.readRemaining]
		}
		n, rerr := c.br.Read(buf)
		if n > 0 {
			nw, werr := c.writeChunkTo(w, buf[:n], 0)
			total += int64(nw)
			if werr != nil {
				if rerr != nil {
					_ = c.fatalReadError(mapReadErr(rerr))
				}
				return total, werr
			}
		}
		if rerr != nil {
			return total, c.fatalReadError(mapReadErr(rerr))
		}
	}
	return total, nil
}

// writeChunkTo unmasks, validates, and forwards one frame-payload chunk to w
// The chunk is counted as consumed everywhere (counters advanced, bytes
// discarded from bufio) before the write, since w.Write may fail, panic, or
// re-enter: a resumed Read must not re-unmask it and a re-entrant NextReader must
// not drain the wrong window. An invalid text chunk is still written before the
// error, but poisons the connection first; a destination write error wins the
// return, matching io.Copy
func (c *Conn) writeChunkTo(w io.Writer, chunk []byte, discard int) (int, error) {
	if c.readMasked {
		// readMaskPos carries the rolling key offset across chunks in the frame
		c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, chunk)
	}
	c.readRemaining -= int64(len(chunk))
	var utf8Err error
	if c.readMsgType == Text && !c.readUTF8.Feed(chunk) {
		_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
		utf8Err = c.fatalReadError(errInvalidUTF8)
	}
	if discard > 0 {
		_, _ = c.br.Discard(discard)
	}
	nw, werr := w.Write(chunk)
	if werr == nil && nw != len(chunk) {
		werr = io.ErrShortWrite
	}
	if werr != nil {
		return nw, werr
	}
	return nw, utf8Err
}

// maxReadAheadAlloc caps the buffer pre-allocated by ReadMessage from the first
// frame's advertised length, bounding an up-front allocation a peer could force
// by announcing an enormous frame
const maxReadAheadAlloc = 64 << 10

// ReadMessage reads the next data message in full and returns its type and
// payload in a newly allocated slice. It is a convenience wrapper over NextReader
// and inherits its terminal-error semantics: a read timeout or any other read
// error is latched and not resumable
func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	mt, r, err := c.NextReader()
	if err != nil {
		return 0, nil, err
	}
	// Presize from two lower bounds: readRemaining (the opening frame's announced
	// length, unproven, so capped at maxReadAheadAlloc) and readPeakHint (the
	// largest payload this conn actually delivered, proven, so it collapses steady
	// same-size traffic to one exact-size allocation instead of the growReadBuf
	// ladder). The hint is DoS-gated: used only when readLimit > 0 and clamped to
	// readLimit, so the presize never exceeds the configured ceiling
	ahead := c.readRemaining
	if ahead > maxReadAheadAlloc {
		ahead = maxReadAheadAlloc
	}
	if limit := c.readLimit.Load(); limit > 0 && c.readPeakHint > 0 {
		hint := int64(c.readPeakHint)
		if hint > limit {
			hint = limit
		}
		// +1 spare so the terminating EOF read is taken via r.Read instead of
		// tripping the len==cap growth check and forcing a reallocation
		if hint+1 > ahead {
			ahead = hint + 1
		}
	}
	buf := make([]byte, 0, ahead)
	for {
		if len(buf) == cap(buf) {
			// The declared remaining is a meaningful final-size bound only on a
			// single uncompressed final frame; pass it there so growReadBuf clamps
			// the doubling down to the true size (it never grows toward it)
			var knownRemaining int64
			if c.readFinal && !c.readCompressed {
				knownRemaining = c.readRemaining
			}
			buf = growReadBuf(buf, knownRemaining)
		}
		n, rerr := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if rerr == io.EOF {
			// Learn the proven peak so the next same-size message presizes in one
			// allocation; len(buf) is bytes the peer actually delivered
			if len(buf) > c.readPeakHint {
				c.readPeakHint = len(buf)
			}
			return mt, buf, nil
		}
		if rerr != nil {
			return mt, buf, rerr
		}
	}
}

// growReadBuf returns a copy of buf with larger capacity. Capacity doubles
// (floored at 512 to avoid tiny early reallocations); knownRemaining, when > 0,
// only clamps that doubling DOWN to the exact final size (len(buf) plus the
// declared remainder plus one spare EOF byte). knownRemaining is the peer's
// declared, unverified byte count, so it must never raise the target: growth
// tracks bytes actually delivered, which stops a peer that announces an enormous
// frame but sends little from forcing a matching allocation, while the clamp
// still keeps a genuinely large final frame from over-allocating past its true
// size
func growReadBuf(buf []byte, knownRemaining int64) []byte {
	n := cap(buf) * 2
	if n < 512 {
		n = 512
	}
	if knownRemaining > 0 {
		// Compute in int64 and clamp to platform int max for 32-bit builds
		exact := int64(len(buf)) + knownRemaining + 1
		if exact > maxReadBufCap {
			exact = maxReadBufCap
		}
		if exact < int64(n) {
			n = int(exact)
		}
	}
	grown := make([]byte, len(buf), n)
	copy(grown, buf)
	return grown
}

// maxReadBufCap is the largest capacity growReadBuf can request (platform int
// max), bounding the int64 size arithmetic before conversion back to int
const maxReadBufCap = int64(^uint(0) >> 1)

// deflateWireBound returns an upper bound on the compressed wire size of a
// permessage-deflate message whose decompressed size is at most limit. deflate
// falls back to stored blocks on incompressible input, adding at most 5 bytes of
// framing per 65535-byte block (~limit/13107); limit/8192 + 64 covers that
// expansion conservatively, so an at-limit incompressible message passes the
// compressed-size DoS guard while a genuinely oversized compressed input is still
// rejected. The decompressed size is separately capped by decompressCap
func deflateWireBound(limit int64) int64 {
	over := limit/8192 + 64
	if over > math.MaxInt64-limit {
		return math.MaxInt64
	}
	return limit + over
}
