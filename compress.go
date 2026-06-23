package ws

import (
	"errors"
	"io"

	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/httphead"
	"github.com/nickeodash/maws/internal/pmd"
	"github.com/nickeodash/maws/internal/pool"
)

// permessage-deflate (RFC 7692) wiring. maws v1 uses NO context takeover in
// either direction: every message is compressed and decompressed independently
// with a per-message dictionary reset, served by the pooled deflate codec in
// internal/pmd (klauspost by default; pluggable via FlateFactory). The handshake
// negotiation lives in negotiateCompression; the
// per-connection read/write codec helpers live here and are driven from read.go
// and write.go.

// defaultCompressionLevel is the flate level used for outbound compressed
// messages once permessage-deflate is negotiated. Level 1 (flate.BestSpeed)
// matches gorilla/websocket's default: a fast level that still compresses.
const defaultCompressionLevel = 1

// errInvalidDeflate is the permanent read error when a permessage-deflate
// message body fails to inflate (a corrupt DEFLATE stream). The connection is
// failed with close 1002 (RFC 7692 §7.1 leaves the failure code to the
// implementation; a protocol error is the natural choice).
var errInvalidDeflate = errors.New("ws: invalid compressed message")

// negotiateCompression runs the server-side permessage-deflate negotiation
// (RFC 7692 §5.1) for an upgrade. Given the client's Sec-WebSocket-Extensions
// header value lines, it FORCES server_no_context_takeover and
// client_no_context_takeover (maws v1 retains no cross-message dictionary in
// either direction) and DECLINES any offer that requests a reduced
// server->client LZ77 window: the deflate codec emits a full 32 KiB (15-bit)
// window (true for both the default klauspost engine and stdlib compress/flate),
// so agreeing to a smaller one would put a non-compliant stream on the wire —
// declining such an offer is conformant (RFC 7692 §7.1.2).
//
// It returns the response Sec-WebSocket-Extensions value and ok=true when a
// valid offer is accepted, or "" and ok=false when the header is malformed or
// no acceptable offer is present (the connection then runs uncompressed).
func negotiateCompression(extHeaders []string) (responseValue string, ok bool) {
	offers, err := httphead.ParseExtensions(extHeaders)
	if err != nil {
		return "", false
	}
	_, resp, ok := httphead.NegotiateDeflate(offers, httphead.DeflateConfig{
		ServerNoContextTakeover:    true,
		ClientNoContextTakeover:    true,
		DeclineReducedServerWindow: true,
	})
	return resp, ok
}

// clientDeflateOffer returns the Sec-WebSocket-Extensions request value a Dialer
// advertises when Dialer.Compression is set: maws's no-context-takeover offer,
//
//	permessage-deflate; server_no_context_takeover; client_no_context_takeover
//
// rendered through httphead.OfferDeflate so the offer cannot drift from the
// server-side response renderer (gorilla parity, probe-pinned). v1 offers no
// window-bits parameters — the codec uses the full 32 KiB (15-bit) window in both
// directions.
func clientDeflateOffer() string {
	return httphead.OfferDeflate(httphead.DeflateParams{
		ServerNoContextTakeover: true,
		ClientNoContextTakeover: true,
	})
}

// applyDeflateResponse runs the client-side permessage-deflate decision from the
// server's Sec-WebSocket-Extensions RESPONSE header value lines (never the
// offer). It returns true ONLY when the server accepted a single valid
// permessage-deflate element that maws's codec can honor: the header parses
// (RFC 6455 §9.1) and clears httphead.AcceptDeflateResponse (server_no_context_
// takeover required, client_max_window_bits rejected; see that function). A
// malformed header, an unsolicited or invalid response, or no permessage-deflate
// element returns false and the connection runs uncompressed — the mirror of the
// server's negotiateCompression.
func applyDeflateResponse(extHeaders []string) bool {
	exts, err := httphead.ParseExtensions(extHeaders)
	if err != nil {
		return false
	}
	_, ok := httphead.AcceptDeflateResponse(exts)
	return ok
}

// enableCompression activates negotiated permessage-deflate on the connection:
// read-side decompression and write-side compression both turn on, write
// compression defaults enabled (gorilla parity), and the flate level defaults to
// defaultCompressionLevel. Called once from newConn before the conn is handed to
// the application, so the field writes race nothing.
func (c *Conn) enableCompression() {
	c.readDeflate = true
	c.writeDeflate = true
	c.enableWriteCompression = true
	c.compressionLevel = defaultCompressionLevel
}

// shouldCompressData reports whether a data message of n bytes and the given
// opcode is sent compressed: only when permessage-deflate was negotiated for
// writes, write compression is enabled, the opcode is a data opcode (control
// frames are never compressed, RFC 7692 §6.1), and the message is non-empty (an
// empty message would deflate to a 1-byte body for no benefit, so it goes out
// uncompressed with RSV1=0 — the compression threshold floor). Callers hold mu.
func (c *Conn) shouldCompressData(op frame.Opcode, n int) bool {
	if !c.writeDeflate || !c.enableWriteCompression {
		return false
	}
	if op != frame.OpText && op != frame.OpBinary {
		return false
	}
	return n > 0
}

// decompressCap is the maximum decompressed size the read path allows for an
// inbound permessage-deflate message — the zip-bomb cap. It is the configured
// read limit when set, otherwise the default; always > 0 so the pmd guard is
// never disabled. Owned by the reading goroutine.
func (c *Conn) decompressCap() int {
	if c.readLimit > 0 {
		return int(c.readLimit)
	}
	return defaultMaxMessageSize
}

// compress deflates src into the conn-owned writeCompBuf (reused across
// messages, so steady-state compressed writes allocate only the codec's growth)
// and returns the RFC 7692 §7.2.1 message body (sync-flush tail stripped) using
// the no-context-takeover pooled deflate codec. Callers hold mu.
func (c *Conn) compress(src []byte) ([]byte, error) {
	dst := c.writeCompBuf[:0]
	// A raw message ≥128 KiB pushes the deflated body across
	// compressedPeakBufThreshold (incompressible → STORED, ~src bytes) OR dribbles
	// out in many small huffman chunks (compressible) — both make writeCompBuf churn
	// every message. Pre-size from an upper bound on the STORED-block output
	// (src + ~5 B/64 KiB + 4 B sync-flush tail) so the appendWriter never grows the
	// pooled buffer. Out-of-range (>2 MiB margin) falls through to today's path.
	if len(src) >= pool.MinMid {
		if n := len(src) + len(src)>>6 + 64; n <= pool.MaxMid {
			c.writeCompRef = pool.GetMid(n)
			dst = (*c.writeCompRef)[:0]
		}
	}
	out, err := pmd.PoolFor(nil).Compress(dst, src, c.compressionLevel)
	if err != nil {
		if c.writeCompRef != nil {
			pool.PutMid(c.writeCompRef)
			c.writeCompRef = nil
		}
		return nil, err
	}
	if c.writeCompRef != nil && cap(out) != cap(*c.writeCompRef) {
		// Margin defied (defensive): Compress grew past the pooled class → out is a
		// fresh-make, the pooled buffer abandoned. Recycle it now; the post-write hook
		// then sees writeCompRef==nil and falls back to shrinkPeakComp.
		pool.PutMid(c.writeCompRef)
		c.writeCompRef = nil
	}
	c.writeCompBuf = out // retain grown capacity for reuse (unchanged when unpooled)
	return out, nil
}

// decompress inflates an inbound permessage-deflate message body (the sync-flush
// tail is re-appended by the codec) into a fresh, caller-owned slice bounded by
// decompressCap. Owned by the reading goroutine.
func (c *Conn) decompress(comp []byte) ([]byte, error) {
	return pmd.PoolFor(nil).Decompress(nil, comp, c.decompressCap())
}

// collectCompressed reads the entire current compressed message — every frame
// from the current cursor through the FIN frame, unmasking in place and
// consuming interleaved control frames at fragment boundaries via advanceFrame —
// into the conn-owned, reused scratch (readCompBuf) and returns it. The returned
// slice aliases readCompBuf and is valid only until the next call.
//
// Accumulation is bounded by decompressCap: DEFLATE cannot meaningfully expand
// its input, so a compressed body larger than the decompressed cap would exceed
// it once inflated; the overflow surfaces as close 1009 + errReadLimit, the same
// "message too big" observable the decompressed-size cap produces.
func (c *Conn) collectCompressed() ([]byte, error) {
	capLimit := c.decompressCap()
	buf := c.readCompBuf[:0]
	for {
		for c.readRemaining > 0 {
			if len(buf) > capLimit {
				_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
				c.readCompBuf = buf
				return nil, c.fatalReadError(errReadLimit)
			}
			// Read at most one capped chunk so a huge claimed frame length never
			// pre-allocates ahead of arriving bytes.
			chunk := c.readRemaining
			if chunk > maxReadAheadAlloc {
				chunk = maxReadAheadAlloc
			}
			off := len(buf)
			end := off + int(chunk)
			if end > cap(buf) {
				grown := make([]byte, end, growCompCap(end))
				copy(grown, buf)
				buf = grown
			} else {
				buf = buf[:end]
			}
			n, err := c.br.Read(buf[off:end])
			buf = buf[:off+n]
			if n > 0 {
				if c.readMasked {
					c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, buf[off:off+n])
				}
				c.readRemaining -= int64(n)
			}
			if err != nil {
				c.readCompBuf = buf
				return nil, c.fatalReadError(mapReadErr(err))
			}
		}
		if c.readFinal {
			break
		}
		if err := c.advanceFrame(); err != nil {
			c.readCompBuf = buf
			return nil, err
		}
	}
	c.readCompBuf = buf
	return buf, nil
}

// growCompCap chooses a capacity of at least need for the compressed scratch
// buffer, doubling from a 512-byte floor so reallocation is amortized; the
// buffer is retained across messages (readCompBuf), so this rarely runs after a
// connection's first few compressed messages.
func growCompCap(need int) int {
	n := 512
	for n < need {
		n *= 2
	}
	return n
}

// inflateMessage reads and decompresses the entire current compressed message,
// returning the inflated body as a fresh slice. Decompressed-size overflow →
// close 1009 + errReadLimit; a corrupt DEFLATE stream → close 1002 +
// errInvalidDeflate; invalid UTF-8 in an inflated TEXT message → close 1007 +
// errInvalidUTF8 (RFC 6455 §8.1 applies to the DECOMPRESSED bytes). Every error
// is permanent.
func (c *Conn) inflateMessage() ([]byte, error) {
	comp, err := c.collectCompressed()
	if err != nil {
		return nil, err
	}
	out, err := c.decompress(comp)
	if err != nil {
		if err == pmd.ErrTooLarge {
			_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
			return nil, c.fatalReadError(errReadLimit)
		}
		_ = c.writeControl(frame.OpClose, formatClose(StatusProtocolError, "invalid compressed data"))
		return nil, c.fatalReadError(errInvalidDeflate)
	}
	if c.readMsgType == Text {
		// UTF-8 is validated on the DECOMPRESSED bytes, not the compressed frame
		// payload. The whole body is available at once, so feed-then-Done is
		// equivalent to the uncompressed path's incremental validation.
		c.readUTF8.Reset()
		if !c.readUTF8.Feed(out) || !c.readUTF8.Done() {
			_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
			return out, c.fatalReadError(errInvalidUTF8)
		}
	}
	return out, nil
}

// readInflatedRead serves the current compressed message to a messageReader. It
// inflates the whole message on the first call (storing the body in readInflated)
// and then streams it from readInflatedPos, returning io.EOF once the body is
// fully delivered — the same end-of-message signal the uncompressed reader uses —
// and clearing the message state. Callers have already checked the stale-handle,
// consumed, and read-error guards.
func (c *Conn) readInflatedRead(p []byte) (int, error) {
	if !c.readInflateDone {
		out, err := c.inflateMessage()
		if err != nil {
			return 0, err
		}
		c.readInflated = out
		c.readInflatedPos = 0
		c.readInflateDone = true
	}
	if c.readInflatedPos >= len(c.readInflated) {
		c.readMsgType = 0 // fully delivered: end of message
		// Release the compressed-body and inflated-body scratch if either grew
		// oversized (M3): an idle connection that once received one large
		// compressed message must not pin its peak buffers (up to ReadLimit) for
		// the rest of its life. Sub-threshold buffers are kept for reuse.
		c.readCompBuf = shrinkPeakComp(c.readCompBuf) // compressed input: ~80KiB for incompressible 64KiB
		c.readInflated = shrinkPeak(c.readInflated)   // decompressed output: ≤64KiB, plain bound suffices
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	n := copy(p, c.readInflated[c.readInflatedPos:])
	c.readInflatedPos += n
	return n, nil
}
