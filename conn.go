package ws

import (
	"bufio"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/utf8x"
)

// defaultWriteBufferSize is the per-fragment payload capacity used by NextWriter
// when WriteBufferSize is left zero. It does not limit message size — NextWriter
// fragments a longer message across many frames of this size.
const defaultWriteBufferSize = 4096

// defaultMaxMessageSize is the inbound read limit applied when MaxMessageSize is
// left zero (32 MiB, also the default zip-bomb cap for M3). A message exceeding
// the limit fails with close 1009.
const defaultMaxMessageSize = 32 << 20

// errCloseSent is the sticky write error returned by every write attempted after
// a Close frame has gone out (RFC 6455 §5.5.1: no data frames follow a Close).
var errCloseSent = errors.New("ws: close frame already sent")

// ErrControlTooLong is returned by Close (reason >123 bytes) and Ping (data >125
// bytes): a control-frame payload cannot exceed 125 bytes (RFC 6455 §5.5), so the
// frame is rejected without sending anything. It is an exported sentinel so
// callers can errors.Is against it without importing an internal package.
var ErrControlTooLong = errors.New("ws: control frame payload exceeds 125 bytes")

// peakBufThreshold is the capacity above which a per-connection reassembly or
// compression buffer is RELEASED (rather than retained at len 0) once the message
// it held has been delivered (M3). A connection that once received or sent one
// large message would otherwise pin up to ReadLimit bytes for its entire
// lifetime — N idle connections × that peak is a memory-amplification DoS. The
// common small-message path keeps its sub-threshold buffer (no realloc, so the
// allocation-free steady state is preserved); only an oversized buffer is dropped.
const peakBufThreshold = 64 << 10

// compressedPeakBufThreshold is the (higher) retention bound for the COMPRESSED-
// output permessage-deflate scratch buffers (writeCompBuf, readCompBuf). An
// INCOMPRESSIBLE 64 KiB message deflates to slightly MORE than 64 KiB, so these
// grow to the ~80 KiB size class — just over peakBufThreshold — and the plain
// shrinkPeak would release them every message and force a fresh grow+copy on the
// next (the dominant cost on the 64 KiB random/deflate echo). 128 KiB retains them
// while staying as close as practical to the 64 KiB M3 bound; larger bodies are
// still released.
//
// HONEST M3 NOTE: this is NOT free for the idle-memory budget. A connection that
// processes one >64 KiB compressed message then idles pins these buffers at up to
// 128 KiB each (vs released before) — the compressed-then-idle ceiling rises from
// 64 KiB to 128 KiB per such buffer. A connection that never compressed pins
// nothing. The UNCOMPRESSED accumulation (writerCompBuf) and DECOMPRESSED output
// (readInflated) stay on the plain 64 KiB bound: a 64 KiB body is exactly 65536,
// already retained by shrinkPeak, so they need no raised bound.
const compressedPeakBufThreshold = 128 << 10

// shrinkPeak returns b reset to length 0 for reuse, EXCEPT when its capacity
// exceeds peakBufThreshold, in which case it returns nil so the large backing
// array can be garbage-collected (M3). Callers assign the result back.
func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

// shrinkPeakComp is shrinkPeak with the higher compressedPeakBufThreshold, for the
// permessage-deflate scratch buffers (see the threshold's doc for why).
func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

// connOpts carries the per-connection configuration the Upgrader (server) or
// Dialer (client) resolves at construction. Zero fields take the documented
// defaults.
type connOpts struct {
	subprotocol     string
	writeBufferSize int   // per-fragment payload capacity for NextWriter
	maxMessageSize  int64 // inbound read limit; <=0 means "no limit"
	compression     bool  // permessage-deflate was negotiated for this conn
}

// Conn is a WebSocket connection. Its read side (ReadMessage/NextReader and the
// reader they hand out) is owned by a single goroutine — the documented
// concurrency contract; concurrent reads are not supported. Its write side
// (WriteMessage/NextWriter/Ping/Close) is serialized internally, so any number
// of goroutines may write without interleaving frames on the wire.
//
// A Conn delivered to a Handler by the epoll Engine is WRITE-ONLY: the Engine
// drives reads through its own parser, so ReadMessage/NextReader return
// errEngineRead, Set*Deadline return an error, and SetReadLimit is inert (the
// limit is fixed at upgrade). The write methods behave identically in both
// runtimes.
type Conn struct {
	conn        net.Conn
	isServer    bool
	subprotocol string

	// br is the buffered reader the read loop pulls frame bytes from. For a
	// server it is the bufio.Reader hijacked from net/http (so any bytes a
	// client pipelined past the handshake are already buffered and reach the
	// read side); see Upgrade.
	br *bufio.Reader

	// mu is the write lock, held for the full duration of every write method so
	// concurrent writers serialize at whole-message granularity and a control
	// frame can only slot in BETWEEN data fragments (RFC 6455 §5.4), never tear
	// one. All write-side state below is guarded by it. A sync.Mutex (not a
	// channel) because no caller needs a timed/try acquire — and profiling showed
	// a 1-slot channel's chansend/chanrecv dominate small-message write CPU,
	// whereas an uncontended sync.Mutex.Lock is a single atomic CAS.
	mu sync.Mutex

	writeErr  error // sticky first write failure; all later writes return it
	closeSent bool  // a Close frame has been written (idempotent close, §5.5.1)

	// writeBuf stages NextWriter fragments: MaxHeaderSize bytes of header room
	// followed by writeBufferSize payload bytes. Allocated lazily on the first
	// NextWriter so a connection that only ever calls WriteMessage (which frames
	// through a pooled buffer instead) holds no per-conn write buffer.
	writeBuf        []byte
	writeBufferSize int

	// controlBuf stages one control frame so an interleaved ping/pong/close
	// never disturbs an open message writer's bytes staged in writeBuf.
	controlBuf [frame.MaxHeaderSize + frame.MaxControlPayload]byte

	// wscratch frames a SMALL data message (header + payload ≤ len(wscratch)) in
	// place, so WriteMessage on a tiny payload skips the sync.Pool Get/Put pair.
	// It is a fixed per-conn field (not a per-op heap alloc), used only under mu,
	// so WriteMessage stays zero-allocation. Larger messages keep the pooled path.
	wscratch [256]byte

	// Message-writer state for NextWriter, all guarded by mu. The heavy state is
	// conn-owned; the writer handle carries writerGen so a retained stale handle
	// errors instead of writing into a later message.
	writerGen  uint64
	writerOpen bool
	writerOp   frame.Opcode // opcode of the next frame: message opcode, then continuation
	writerPos  int          // staged payload bytes in writeBuf

	// maskRNG is the masking-key source for CLIENT connections (servers never
	// mask, RFC 6455 §5.1). A conn-owned ChaCha8 seeded once from crypto/rand
	// gives every frame an unpredictable key with no per-frame allocation. nil
	// on server connections. Used only under mu.
	maskRNG *rand.ChaCha8

	// --- permessage-deflate (RFC 7692), resolved at construction by Upgrade. ---
	// readDeflate/writeDeflate are set together when the handshake negotiated
	// permessage-deflate; they gate the read decompression and write compression
	// paths. enableWriteCompression is the application toggle (default true once
	// negotiated, matching gorilla); compressionLevel is the flate level applied
	// to outbound compressed messages. All four are written once before the conn
	// is handed to the caller, so they race nothing.
	readDeflate            bool
	writeDeflate           bool
	enableWriteCompression bool
	compressionLevel       int

	// Write-side compression scratch, guarded by mu. writeCompBuf is the reused
	// per-message compress-output buffer; writerCompBuf accumulates an open
	// compressed NextWriter's body (deflate is per-message, so the whole body is
	// buffered and compressed once on Close); writerCompress flags that the open
	// writer is a compressed data message.
	writeCompBuf   []byte
	writerCompBuf  []byte
	writerCompress bool

	// writeCompRef owns the pooled writeCompBuf backing when a ≥128 KiB message's
	// compressed output was pre-sized from the mid pool (pool.GetMid in compress);
	// nil otherwise. It is returned (pool.PutMid) AFTER writeDataFrameLocked
	// returns — the write fully drained the body or COPIED its unsent tail into the
	// engine queue, so no pooled bytes outlive the call. Guarded by mu.
	writeCompRef *[]byte

	// Read-side compression state, owned by the reading goroutine. readCompressed
	// marks the current inbound message compressed (RSV1 on its first frame);
	// readCompBuf is the reused scratch that accumulates the raw compressed body
	// across fragments; readInflated holds the inflated body and readInflatedPos
	// the delivery cursor; readInflateDone guards inflating exactly once.
	readCompressed  bool
	readCompBuf     []byte
	readInflated    []byte
	readInflatedPos int
	readInflateDone bool

	// --- Read-side state, owned by the single reading goroutine (no lock). ---
	readErr       error           // sticky first read failure
	readFinal     bool            // current frame carries FIN
	readRemaining int64           // unread payload bytes of the current frame
	readMasked    bool            // current frame is masked
	readMaskKey   [4]byte         // masking key of the current frame
	readMaskPos   int             // mask-key offset, threaded across partial reads
	readMsgType   MessageType     // Text/Binary; 0 = no message in progress
	readerGen     uint64          // generation for NextReader handle invalidation
	readLimit     int64           // SetReadLimit / MaxMessageSize; <=0 = no limit
	readMsgCount  int64           // payload bytes of the current message vs readLimit
	readUTF8      utf8x.Validator // incremental text-message validation

	// Conn-owned read scratch so the hot path never escapes a local.
	readHeaderBuf  [frame.MaxHeaderSize]byte
	readControlBuf [frame.MaxControlPayload]byte
}

// newConn wraps an established connection. br is the buffered reader the read
// loop reads from (the hijacked reader for a server, so pipelined bytes are
// preserved). isServer selects the masking direction: a server never masks its
// writes and requires masked client frames; a client masks its writes.
func newConn(nc net.Conn, br *bufio.Reader, isServer bool, opts connOpts) *Conn {
	wbs := opts.writeBufferSize
	if wbs <= 0 {
		wbs = defaultWriteBufferSize
	}
	c := &Conn{
		conn:            nc,
		isServer:        isServer,
		subprotocol:     opts.subprotocol,
		br:              br,
		writeBufferSize: wbs,
		readLimit:       opts.maxMessageSize,
	}
	if !isServer {
		// A client masks every frame (RFC 6455 §5.3). crypto/rand seeds the
		// per-conn generator once; it is documented never to fail, and an
		// unpredictable key is a protocol requirement with no degraded mode.
		var seed [32]byte
		if _, err := cryptorand.Read(seed[:]); err != nil {
			panic("ws: cannot seed masking source: " + err.Error())
		}
		c.maskRNG = rand.NewChaCha8(seed)
	}
	if opts.compression {
		c.enableCompression()
	}
	return c
}

// Subprotocol returns the negotiated subprotocol, or "" if none was negotiated.
func (c *Conn) Subprotocol() string { return c.subprotocol }

// NetConn returns the underlying transport. Reading from or writing to it
// directly corrupts the WebSocket framing; it is exposed for deadline tuning,
// address inspection, and similar low-level needs.
//
// Under the epoll Engine this returns a WRITE-ONLY shim, not a real socket: its
// Read always errors, its Set*Deadline methods error (the fd is detached from the
// netpoller), and only LocalAddr/RemoteAddr and the framed write path are usable.
func (c *Conn) NetConn() net.Conn { return c.conn }

// SetReadDeadline sets the read deadline on the underlying connection. After a
// read times out the WebSocket state is corrupt and all later reads error. A
// zero time disables the deadline.
//
// Under the epoll Engine this returns an error (the Engine fd has no netpoller
// deadline): use an app-side idle timer plus CloseNow instead.
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// SetWriteDeadline sets the write deadline on the underlying connection. After a
// write times out the WebSocket state is corrupt and all later writes error. A
// zero time disables the deadline.
//
// Under the epoll Engine this returns an error (the Engine fd has no netpoller
// deadline): use an app-side idle timer plus CloseNow instead.
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// SetReadLimit sets the maximum size in bytes of an inbound message. A message
// exceeding the limit fails the connection with close 1009 and the read returns
// an error. A non-positive limit disables the check. It overrides the
// Upgrader.MaxMessageSize default.
//
// Under the epoll Engine SetReadLimit has NO EFFECT: the inbound limit is fixed at
// upgrade by EngineOptions.Upgrader.MaxMessageSize and drives the Engine's parser,
// which this Conn does not own. (The return type is void, so this cannot fail
// loud — hence this note.)
func (c *Conn) SetReadLimit(limit int64) { c.readLimit = limit }

// Close starts a graceful close: it sends a Close frame carrying code and reason
// exactly once (subsequent calls are no-ops), after which the read side
// completes the handshake when it receives the peer's Close echo and surfaces it
// as a read error (see CloseStatus). It does NOT close the underlying transport;
// call CloseNow (typically once a read returns a close error) to release the
// socket.
//
// An empty reason with code StatusNormalClosure is the usual graceful close. A
// reason longer than 123 bytes cannot fit a control frame and yields
// ErrControlTooLong without sending anything (2 code bytes + reason must be ≤125).
func (c *Conn) Close(code StatusCode, reason string) error {
	err := c.writeControl(frame.OpClose, formatClose(code, reason))
	if err == errCloseSent {
		return nil // already closed: idempotent
	}
	return err
}

// CloseNow closes the underlying transport immediately, without a close
// handshake. It is safe to call concurrently with other methods and unblocks a
// stuck read or write.
func (c *Conn) CloseNow() error { return c.conn.Close() }

// lock acquires the write lock, blocking until it is free.
func (c *Conn) lock() { c.mu.Lock() }

// unlock releases the write lock.
func (c *Conn) unlock() { c.mu.Unlock() }

// checkWritable reports the sticky write error, or errCloseSent once a Close
// frame has gone out. Callers must hold mu.
func (c *Conn) checkWritable() error {
	if c.writeErr != nil {
		return c.writeErr
	}
	if c.closeSent {
		return errCloseSent
	}
	return nil
}

// write pushes p to the transport, recording the first failure as the permanent
// connection write error. Callers must hold mu.
func (c *Conn) write(p []byte) error {
	if _, err := c.conn.Write(p); err != nil {
		c.writeErr = err
		return err
	}
	return nil
}

// newMaskKey returns a fresh masking key from the conn-owned generator. Client
// connections only; callers must hold mu (the generator is not concurrency-safe
// and is shared with the control-frame writer).
func (c *Conn) newMaskKey() [4]byte {
	n := c.maskRNG.Uint64()
	return [4]byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
}

// writeControl frames and sends one control message (ping/pong/close) through
// the dedicated controlBuf so it never disturbs an open message writer. It
// acquires mu for the whole call, so it slots a whole control frame between data
// fragments (RFC 6455 §5.4). A Close marks closeSent. It is best-effort from the
// read path (auto-pong, close echo) where the error is intentionally dropped,
// and the public Close/Ping surface its result.
func (c *Conn) writeControl(op frame.Opcode, data []byte) error {
	if len(data) > frame.MaxControlPayload {
		return ErrControlTooLong
	}
	c.lock()
	defer c.unlock()
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}
	start, err := encodeHeaderInto(c.controlBuf[:], h)
	if err != nil {
		return err
	}
	copy(c.controlBuf[frame.MaxHeaderSize:], data)
	if !c.isServer {
		frame.Mask(h.MaskKey, 0, c.controlBuf[frame.MaxHeaderSize:frame.MaxHeaderSize+len(data)])
	}
	if err := c.write(c.controlBuf[start : frame.MaxHeaderSize+len(data)]); err != nil {
		return err
	}
	if op == frame.OpClose {
		c.closeSent = true
	}
	return nil
}

// formatClose builds a Close-frame payload: a 2-byte big-endian code followed by
// the reason text (RFC 6455 §5.5.1). Code 1005 ("no status received") is illegal
// on the wire and yields an empty payload, regardless of reason.
func formatClose(code StatusCode, reason string) []byte {
	if code == statusNoStatusReceived {
		return nil
	}
	buf := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(buf, uint16(code))
	copy(buf[2:], reason)
	return buf
}
