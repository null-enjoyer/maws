package maws

import (
	"bufio"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

const defaultWriteBufferSize = 4096

const defaultMaxMessageSize = 32 << 20

var errCloseSent = errors.New("ws: close frame already sent")

var ErrControlTooLong = errors.New("ws: control frame payload exceeds 125 bytes")

const peakBufThreshold = 64 << 10

const compressedPeakBufThreshold = 128 << 10

func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

type connOpts struct {
	subprotocol     string
	writeBufferSize int
	maxMessageSize  int64
	compression     bool
	flateFactory    pmd.FlateFactory
}

type Conn struct {
	conn        net.Conn
	isServer    bool
	subprotocol string

	br *bufio.Reader

	mu sync.Mutex

	writeErr  error
	closeSent bool

	writeBuf        []byte
	writeBufferSize int

	controlBuf [frame.MaxHeaderSize + frame.MaxControlPayload]byte

	wscratch [256]byte

	writerGen  uint64
	writerOpen bool
	writerOp   frame.Opcode
	writerPos  int

	maskRNG *rand.ChaCha8

	readDeflate            bool
	writeDeflate           bool
	enableWriteCompression bool
	compressionLevel       int

	flateFactory pmd.FlateFactory

	writeCompBuf   []byte
	writerCompBuf  []byte
	writerCompress bool

	writeCompRef *[]byte

	readCompressed  bool
	readCompBuf     []byte
	readInflated    []byte
	readInflatedPos int
	readInflateDone bool

	readErr       error
	readFinal     bool
	readRemaining int64
	readMasked    bool
	readMaskKey   [4]byte
	readMaskPos   int
	readMsgType   MessageType
	readerGen     uint64
	readLimit     int64
	readMsgCount  int64
	readUTF8      utf8x.Validator

	readHeaderBuf  [frame.MaxHeaderSize]byte
	readControlBuf [frame.MaxControlPayload]byte
}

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
		flateFactory:    opts.flateFactory,
	}
	if !isServer {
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

func (c *Conn) Subprotocol() string { return c.subprotocol }

func (c *Conn) NetConn() net.Conn { return c.conn }

func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

func (c *Conn) SetReadLimit(limit int64) { c.readLimit = limit }

func (c *Conn) Close(code StatusCode, reason string) error {
	err := c.writeControl(frame.OpClose, formatClose(code, reason))
	if err == errCloseSent {
		return nil
	}
	return err
}

func (c *Conn) CloseNow() error { return c.conn.Close() }

func (c *Conn) lock()   { c.mu.Lock() }
func (c *Conn) unlock() { c.mu.Unlock() }

func (c *Conn) checkWritable() error {
	if c.writeErr != nil {
		return c.writeErr
	}
	if c.closeSent {
		return errCloseSent
	}
	return nil
}

func (c *Conn) write(p []byte) error {
	if _, err := c.conn.Write(p); err != nil {
		c.writeErr = err
		return err
	}
	return nil
}

func (c *Conn) newMaskKey() [4]byte {
	n := c.maskRNG.Uint64()
	return [4]byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
}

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

func formatClose(code StatusCode, reason string) []byte {
	if code == statusNoStatusReceived {
		return nil
	}
	buf := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(buf, uint16(code))
	copy(buf[2:], reason)
	return buf
}
