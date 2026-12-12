package autobahn

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// Replay peer responses without waiting for real network timeouts
type scriptedPeer struct {
	net.Conn
	input    *bytes.Reader
	terminal error
}

func (p scriptedPeer) Read(b []byte) (int, error) {
	if p.input.Len() == 0 {
		return 0, p.terminal
	}
	return p.input.Read(b)
}
func (scriptedPeer) Write(b []byte) (int, error) { return len(b), nil }
func (scriptedPeer) SetDeadline(time.Time) error { return nil }

func replayPeer(terminal error, frames ...rawFrame) *client {
	var wire []byte
	for _, f := range frames {
		wire = append(wire, encodeFrame(f)...)
	}
	peer := scriptedPeer{input: bytes.NewReader(wire), terminal: terminal}
	return &client{conn: peer, br: bufio.NewReader(peer), maskSends: true}
}

func TestEchoVerdictsRejectInvalidReplies(t *testing.T) {
	body := []byte("hello")
	text := dataFrame(opText, body)
	closeOK := closeFrame(1000, nil)
	for _, tc := range []struct {
		reason string
		frames []rawFrame
	}{
		{"dropped", []rawFrame{text}},
		{"close code", []rawFrame{text, closeFrame(1002, nil)}},
		{"no data", []rawFrame{closeOK}},
		{"second data", []rawFrame{text, text, closeOK}},
		{"unexpected echo opcode", []rawFrame{dataFrame(3, nil), closeOK}},
		{"echo opcode", []rawFrame{dataFrame(opBinary, body), closeOK}},
		{"payload mismatch", []rawFrame{dataFrame(opText, []byte("other")), closeOK}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			plain := expectEcho(replayPeer(io.EOF, tc.frames...), 0, opText, body, text)
			compressed := expectEchoMsg(replayPeer(io.EOF, tc.frames...), 0, 0, opText, body)
			for _, err := range []error{plain, compressed} {
				if err == nil || !strings.Contains(err.Error(), tc.reason) {
					t.Errorf("want %q, got %v", tc.reason, err)
				}
			}
		})
	}
	bad := rawFrame{fin: true, opcode: opText, rsv1: true, payload: []byte{0xff}}
	if err := expectEchoMsg(replayPeer(io.EOF, bad, closeOK), 0, 0, opText, body); err == nil || !strings.Contains(err.Error(), "inflate") {
		t.Fatalf("invalid deflate reply: %v", err)
	}
}

func TestControlVerdicts(t *testing.T) {
	pong := dataFrame(opPong, []byte("unexpected"))
	normal := closeFrame(1000, nil)
	failure := closeFrame(1002, nil)
	want := [][]byte{[]byte("expected")}
	codes := []int{1002}
	for _, frames := range [][]rawFrame{nil, {failure}, {normal}, {pong, normal}} {
		if err := expectPongs(replayPeer(io.EOF, frames...), 0, want); err == nil {
			t.Errorf("accepted incorrect pong sequence: %v", frames)
		}
	}
	for _, frames := range [][]rawFrame{nil, {failure}, {pong, normal}} {
		if err := expectCleanClose(replayPeer(io.EOF, frames...), []int{1000}); err == nil {
			t.Errorf("accepted invalid close: %v", frames)
		}
	}
	if err := expectFail(replayPeer(io.EOF, pong, failure), 0, codes, true); err == nil {
		t.Error("allowed pong after protocol violation")
	}
	if err := expectFail(replayPeer(io.EOF, normal), 0, codes, true); err == nil {
		t.Error("allowed normal close after protocol violation")
	}
	if err := expectFail(replayPeer(io.EOF), 0, codes, true); err != nil {
		t.Errorf("rejected permitted TCP drop: %v", err)
	}
}

func TestTimeoutIsNotAConformantDrop(t *testing.T) {
	stalled := func() *client { return replayPeer(fmt.Errorf("read: %w", os.ErrDeadlineExceeded)) }
	for _, err := range []error{
		expectEcho(stalled(), 0, opText, nil),
		expectEchoMsg(stalled(), 0, 0, opText, nil),
		expectPongs(stalled(), 0, nil),
		expectFail(stalled(), 0, []int{1002}, true),
		expectCleanClose(stalled(), []int{1000}),
	} {
		if err == nil || !strings.Contains(err.Error(), "timed out") {
			t.Errorf("expected a timeout verdict, got %v", err)
		}
	}
}

func TestPeerRejectsTruncatedFrames(t *testing.T) {
	for _, wire := range [][]byte{{0x81}, {0x82, 126, 0}, {0x82, 127, 0}, {0x81, 128, 0}, {0x81, 2, 'a'}} {
		c := client{br: bufio.NewReader(bytes.NewReader(wire))}
		if _, err := c.readFrame(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("wire %x: %v", wire, err)
		}
	}
}

func TestHandshakeRejectsInvalidPeer(t *testing.T) {
	for _, wire := range []string{
		"HTTP/1.1 403 Forbidden\r\n\r\n",
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: other\r\n\r\n",
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: wrong\r\n\r\n",
		"HTTP/1.1 101",
	} {
		c := replayPeer(io.EOF)
		c.br = bufio.NewReader(strings.NewReader(wire))
		if err := c.handshake("example.org", ""); err == nil {
			t.Errorf("accepted %q", wire)
		}
	}
}

func TestFragmentationVerdictsRequireEchoAndOrderedPongs(t *testing.T) {
	normal := closeFrame(1000, nil)
	for _, tc := range section5() {
		var pongs []rawFrame
		switch tc.id {
		case "5.6":
			pongs = []rawFrame{dataFrame(opPong, []byte("ping payload"))}
		case "5.19":
			pongs = []rawFrame{dataFrame(opPong, []byte("pong1")), dataFrame(opPong, []byte("pong2"))}
		default:
			continue
		}
		t.Run(tc.id, func(t *testing.T) {
			for _, peer := range []*client{
				replayPeer(os.ErrDeadlineExceeded),
				replayPeer(io.EOF, closeFrame(1002, nil)),
				replayPeer(io.EOF, normal),
				replayPeer(io.EOF, append(pongs, normal)...),
				replayPeer(io.EOF, append(pongs, dataFrame(opText, []byte("truncated")), normal)...),
			} {
				if err := tc.run(peer); err == nil {
					t.Error("accepted incomplete exchange")
				}
			}
		})
	}
}

func TestCompressionVerdictsRequireNegotiation(t *testing.T) {
	for _, tc := range append(section12(), section13()...) {
		if !strings.HasSuffix(tc.id, ".1") {
			continue
		}
		peer := replayPeer(io.EOF)
		peer.compressed = tc.declined
		if err := tc.run(peer); err == nil || !strings.Contains(err.Error(), "server") {
			t.Errorf("%s: wrong negotiation verdict: %v", tc.id, err)
		}
		if tc.declined {
			peer.compressed = false
			peer.acceptedExt = "server_max_window_bits=8"
			if err := tc.run(peer); err == nil || !strings.Contains(err.Error(), "server_max_window_bits") {
				t.Errorf("%s: accepted residual window parameter", tc.id)
			}
		}
	}
}
