// Package autobahn is a Go-native reproduction of the Autobahn Testsuite
// fuzzingclient, exercising the maws echo server against the case catalog in
// CASES.md (sections 1-10). It speaks raw RFC 6455 over a net.Conn so it can
// emit malformed frames the library's own internal/frame codec would refuse to
// encode, and asserts the server's exact close behaviour per case.
//
// The package is stdlib-only; it adds no dependency to the main module.
package autobahn

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"strings"
	"time"
)

// WebSocket opcodes (RFC 6455 §11.8). Reserved opcodes (3-7, 0xB-0xF) are sent
// by literal value in the malformed-frame cases.
const (
	opCont   byte = 0x0
	opText   byte = 0x1
	opBinary byte = 0x2
	opClose  byte = 0x8
	opPing   byte = 0x9
	opPong   byte = 0xA
)

// rsvAcceptGUID is the RFC 6455 §1.3 handshake magic used to derive
// Sec-WebSocket-Accept from Sec-WebSocket-Key.
const rsvAcceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// rawFrame fully describes one WebSocket frame to put on the wire, with explicit
// control of every header bit so the harness can build frames the protocol
// forbids (reserved opcodes, RSV bits, fragmented control frames, oversized
// control payloads, non-minimal length forms). Client frames are masked by
// default (RFC 6455 §5.1).
type rawFrame struct {
	fin    bool
	rsv1   bool
	rsv2   bool
	rsv3   bool
	opcode byte
	// payload is the UNMASKED application payload; encodeFrame masks it in place
	// using a random key when masked is true.
	payload []byte

	// masked controls the mask bit and whether payload is XOR-masked. The harness
	// sets it true on every client frame (a server requires masked client frames).
	masked  bool
	maskKey [4]byte // explicit key; a zero key means "pick a random one"
	keySet  bool

	// lenForm forces the length encoding form: 0 = minimal (default), 16 = force
	// the 2-byte extended length, 64 = force the 8-byte extended length. Used to
	// exercise non-minimal encodings. The declared length is always len(payload).
	lenForm int
}

// rsvFromBits sets rsv1/rsv2/rsv3 from the 3-bit field used by CASES.md §3
// (bit0=RSV1, bit1=RSV2, bit2=RSV3).
func (f *rawFrame) rsvFromBits(bits byte) {
	f.rsv1 = bits&0x1 != 0
	f.rsv2 = bits&0x2 != 0
	f.rsv3 = bits&0x4 != 0
}

// encodeFrame serialises f to wire bytes, masking the payload in place when
// requested. It never validates the header, so any malformed combination is
// emitted verbatim.
func encodeFrame(f rawFrame) []byte {
	b0 := f.opcode & 0x0f
	if f.fin {
		b0 |= 0x80
	}
	if f.rsv1 {
		b0 |= 0x40
	}
	if f.rsv2 {
		b0 |= 0x20
	}
	if f.rsv3 {
		b0 |= 0x10
	}

	out := make([]byte, 0, len(f.payload)+14)
	out = append(out, b0)

	n := len(f.payload)
	var b1 byte
	if f.masked {
		b1 = 0x80
	}

	form := f.lenForm
	if form == 0 {
		switch {
		case n > 0xFFFF:
			form = 64
		case n > 125:
			form = 16
		default:
			form = 7
		}
	}
	switch form {
	case 7:
		out = append(out, b1|byte(n))
	case 16:
		out = append(out, b1|126)
		var ext [2]byte
		binary.BigEndian.PutUint16(ext[:], uint16(n))
		out = append(out, ext[:]...)
	case 64:
		out = append(out, b1|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		out = append(out, ext[:]...)
	}

	if f.masked {
		key := f.maskKey
		if !f.keySet && key == ([4]byte{}) {
			k := mrand.Uint32()
			key = [4]byte{byte(k), byte(k >> 8), byte(k >> 16), byte(k >> 24)}
		}
		out = append(out, key[:]...)
		for i, c := range f.payload {
			out = append(out, c^key[i&3])
		}
	} else {
		out = append(out, f.payload...)
	}
	return out
}

// recvFrame is a frame read back from the server. Server frames are never masked
// (RFC 6455 §5.1), so payload holds the decoded application bytes.
type recvFrame struct {
	fin     bool
	rsv     byte
	opcode  byte
	payload []byte
}

// client is a raw RFC 6455 client over a single TCP connection. When a
// permessage-deflate offer is sent at handshake time and the server accepts,
// compressed is set and acceptedExt holds the server's response extension value;
// the compression send/recv helpers in compress.go then deflate outgoing data
// frames and inflate incoming RSV1 data frames (RFC 7692, no context takeover).
type client struct {
	conn net.Conn
	br   *bufio.Reader

	// maskSends controls whether outbound frames are masked. The fuzzingclient
	// role (the default, dialing the maws SERVER) masks every frame per
	// RFC 6455 §5.1. The fuzzingserver role (acceptPeer, driving the maws
	// CLIENT) leaves frames unmasked, as a server must. readFrame already
	// unmasks either direction, so the case catalog is shared by both roles.
	maskSends bool

	compressed  bool   // peer negotiated permessage-deflate
	acceptedExt string // raw Sec-WebSocket-Extensions response value (may be "")
}

// dial opens a TCP connection and performs the RFC 6455 handshake with no
// extension offer (the §1-10 path).
func dial(addr string) (*client, error) { return dialExt(addr, "") }

// dialExt opens a TCP connection to addr (host:port) and performs the RFC 6455
// client opening handshake against path "/", sending extOffer as the
// Sec-WebSocket-Extensions request header (omitted when empty), validating the
// 101 response and Sec-WebSocket-Accept, and recording any accepted
// permessage-deflate response.
func dialExt(addr, extOffer string) (*client, error) {
	nc, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	c := &client{conn: nc, br: bufio.NewReaderSize(nc, 1<<16), maskSends: true}
	if err := c.handshake(addr, extOffer); err != nil {
		nc.Close()
		return nil, err
	}
	return c, nil
}

// handshake performs the client opening handshake: compute a random key, send
// the GET upgrade request (with the optional Sec-WebSocket-Extensions offer),
// parse the response, verify it is a 101 with the expected Sec-WebSocket-Accept,
// and record whether the server accepted permessage-deflate.
func (c *client) handshake(host, extOffer string) error {
	var keyBytes [16]byte
	binary.LittleEndian.PutUint64(keyBytes[0:8], mrand.Uint64())
	binary.LittleEndian.PutUint64(keyBytes[8:16], mrand.Uint64())
	key := base64.StdEncoding.EncodeToString(keyBytes[:])

	req := "GET / HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n"
	if extOffer != "" {
		req += "Sec-WebSocket-Extensions: " + extOffer + "\r\n"
	}
	req += "\r\n"
	if _, err := c.conn.Write([]byte(req)); err != nil {
		return err
	}

	httpReq, _ := http.NewRequest(http.MethodGet, "http://"+host+"/", nil)
	resp, err := http.ReadResponse(c.br, httpReq)
	if err != nil {
		return fmt.Errorf("read handshake response: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return fmt.Errorf("handshake status = %d, want 101", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		return fmt.Errorf("handshake Upgrade = %q", resp.Header.Get("Upgrade"))
	}
	want := computeAccept(key)
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != want {
		return fmt.Errorf("Sec-WebSocket-Accept = %q, want %q", got, want)
	}
	c.acceptedExt = resp.Header.Get("Sec-WebSocket-Extensions")
	c.compressed = strings.Contains(c.acceptedExt, "permessage-deflate")
	return nil
}

// computeAccept derives the RFC 6455 §4.2.2 Sec-WebSocket-Accept value.
func computeAccept(key string) string {
	h := sha1.New()
	io.WriteString(h, key+rsvAcceptGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// Close closes the underlying transport.
func (c *client) Close() error { return c.conn.Close() }

// setDeadline sets a read/write deadline on the transport.
func (c *client) setDeadline(d time.Duration) {
	_ = c.conn.SetDeadline(time.Now().Add(d))
}

// writeBytes writes b to the transport, optionally chopped into chopsize-byte
// TCP segments (chopsize<=0 writes it whole). Each chunk is a separate Write so
// the server's read path must reassemble across TCP boundaries.
func (c *client) writeBytes(b []byte, chopsize int) error {
	if chopsize <= 0 || chopsize >= len(b) {
		_, err := c.conn.Write(b)
		return err
	}
	for i := 0; i < len(b); i += chopsize {
		end := i + chopsize
		if end > len(b) {
			end = len(b)
		}
		if _, err := c.conn.Write(b[i:end]); err != nil {
			return err
		}
	}
	return nil
}

// send sets the frame's mask bit per the peer's role (masked for the
// fuzzingclient driving a server, unmasked for the fuzzingserver driving a
// client) and writes it, optionally chopped at the TCP level.
func (c *client) send(f rawFrame, chopsize int) error {
	f.masked = c.maskSends
	return c.writeBytes(encodeFrame(f), chopsize)
}

// sendAll writes several frames in order, each chopped at chopsize, on a
// best-effort basis: it stops at the first transport error (the server may have
// already failed the connection and dropped TCP, which is acceptable).
func (c *client) sendAll(chopsize int, frames ...rawFrame) error {
	for _, f := range frames {
		if err := c.send(f, chopsize); err != nil {
			return err
		}
	}
	return nil
}

// readFrame reads exactly one frame from the server. Server frames must be
// unmasked; a masked server frame is still decoded (and surfaced via rsv/opcode)
// so a misbehaving server is observable rather than silently mis-parsed.
func (c *client) readFrame() (recvFrame, error) {
	var h [2]byte
	if _, err := io.ReadFull(c.br, h[:]); err != nil {
		return recvFrame{}, err
	}
	var rf recvFrame
	rf.fin = h[0]&0x80 != 0
	rf.rsv = h[0] & 0x70
	rf.opcode = h[0] & 0x0f
	masked := h[1]&0x80 != 0

	var length uint64
	switch l := h[1] & 0x7f; l {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return recvFrame{}, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return recvFrame{}, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	default:
		length = uint64(l)
	}

	var key [4]byte
	if masked {
		if _, err := io.ReadFull(c.br, key[:]); err != nil {
			return recvFrame{}, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return recvFrame{}, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= key[i&3]
		}
	}
	rf.payload = payload
	return rf, nil
}

// result is the outcome of draining the server until it sends a Close frame or
// drops the connection.
type result struct {
	frames    []recvFrame // every non-close frame received before the close
	closed    bool        // a Close frame was received
	closeCode int         // its status code (1005 for an empty payload)
	dropped   bool        // the connection ended (EOF/reset) without a Close frame
	timedOut  bool        // the read deadline expired with no Close and no drop
}

// collect reads frames until the server sends a Close, the connection ends, or
// the deadline expires. Non-close frames (data echoes, pongs) are accumulated.
func (c *client) collect() result {
	var res result
	for {
		f, err := c.readFrame()
		if err != nil {
			if isTimeout(err) {
				res.timedOut = true
			} else {
				res.dropped = true
			}
			return res
		}
		if f.opcode == opClose {
			res.closed = true
			res.closeCode = closeCodeOf(f.payload)
			return res
		}
		res.frames = append(res.frames, f)
	}
}

// closeCodeOf extracts the status code from a Close payload. An empty payload is
// reported as 1005 ("no status received"); a 1-byte payload as -1.
func closeCodeOf(p []byte) int {
	switch {
	case len(p) == 0:
		return 1005
	case len(p) == 1:
		return -1
	default:
		return int(binary.BigEndian.Uint16(p))
	}
}

// isTimeout reports whether err is an i/o deadline timeout (as opposed to a
// clean EOF or a connection reset, both of which count as a transport drop).
func isTimeout(err error) bool {
	var ne net.Error
	if ok := asNetError(err, &ne); ok {
		return ne.Timeout()
	}
	return false
}

// asNetError is errors.As specialised for net.Error without importing errors at
// every call site.
func asNetError(err error, target *net.Error) bool {
	for err != nil {
		if ne, ok := err.(net.Error); ok {
			*target = ne
			return true
		}
		type unwrapper interface{ Unwrap() error }
		u, ok := err.(unwrapper)
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}
