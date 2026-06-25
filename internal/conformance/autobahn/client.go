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

const (
	opCont   byte = 0x0
	opText   byte = 0x1
	opBinary byte = 0x2
	opClose  byte = 0x8
	opPing   byte = 0x9
	opPong   byte = 0xA
)

const rsvAcceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

type rawFrame struct {
	fin     bool
	rsv1    bool
	rsv2    bool
	rsv3    bool
	opcode  byte
	payload []byte

	masked  bool
	maskKey [4]byte
	keySet  bool

	lenForm int
}

func (f *rawFrame) rsvFromBits(bits byte) {
	f.rsv1 = bits&0x1 != 0
	f.rsv2 = bits&0x2 != 0
	f.rsv3 = bits&0x4 != 0
}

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

type recvFrame struct {
	fin     bool
	rsv     byte
	opcode  byte
	payload []byte
}

type client struct {
	conn net.Conn
	br   *bufio.Reader

	maskSends bool

	compressed  bool
	acceptedExt string
}

func dial(addr string) (*client, error) { return dialExt(addr, "") }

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

func computeAccept(key string) string {
	h := sha1.New()
	io.WriteString(h, key+rsvAcceptGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func (c *client) Close() error { return c.conn.Close() }

func (c *client) setDeadline(d time.Duration) {
	_ = c.conn.SetDeadline(time.Now().Add(d))
}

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

func (c *client) send(f rawFrame, chopsize int) error {
	f.masked = c.maskSends
	return c.writeBytes(encodeFrame(f), chopsize)
}

func (c *client) sendAll(chopsize int, frames ...rawFrame) error {
	for _, f := range frames {
		if err := c.send(f, chopsize); err != nil {
			return err
		}
	}
	return nil
}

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

type result struct {
	frames    []recvFrame
	closed    bool
	closeCode int
	dropped   bool
	timedOut  bool
}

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

func isTimeout(err error) bool {
	var ne net.Error
	if ok := asNetError(err, &ne); ok {
		return ne.Timeout()
	}
	return false
}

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
