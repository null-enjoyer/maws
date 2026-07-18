//go:build linux

package maws

import (
	"io"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// engineConnOf returns the *engineConn backing a server-side *Conn built by the
// Engine, so a test can drive the wmu append point directly
func engineConnOf(t *testing.T, sc *Conn) *engineConn {
	t.Helper()
	ec, ok := sc.conn.(*engineConn)
	if !ok {
		t.Fatalf("server conn is %T, want *engineConn", sc.conn)
	}
	return ec
}

// TestEngineWriteRejectedAfterCloseSent reproduces the data-after-close race
// deterministically. The app sends a close (closeSent set, CLOSE frame on the
// wire) without tearing the engine conn down, then a data frame reaches the wmu
// append point - as a racing app writer that passed checkWritable before the
// close would. The append must be rejected with errCloseSent (proving the gate
// fired with ec.closed still false) and no data frame may follow the close
func TestEngineWriteRejectedAfterCloseSent(t *testing.T) {
	h := &openCaptureHandler{open: make(chan *Conn, 1)}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	conn := dialRawWS(t, srv.URL)

	var sc *Conn
	select {
	case sc = <-h.open:
	case <-time.After(5 * time.Second):
		t.Fatal("HandleOpen not called within 5s")
	}
	if sc == nil {
		t.Fatal("HandleOpen received a nil *Conn")
	}
	ec := engineConnOf(t, sc)

	// The app sends a close: closeSent is set and the CLOSE frame is flushed, but
	// the engine conn is not torn down (ec.closed stays false), which is the exact
	// window the append-time gate must guard
	if err := sc.Close(StatusNormalClosure, ""); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	closeFrame := make([]byte, 4) // 2-byte header + 2-byte status code
	if _, err := io.ReadFull(conn, closeFrame); err != nil {
		t.Fatalf("read close frame: %v", err)
	}
	if op := frame.Opcode(closeFrame[0] & 0x0f); op != frame.OpClose {
		t.Fatalf("first frame opcode = %v, want close", op)
	}

	// A data frame at the append point after the close must append nowhere.
	// errCloseSent (not errEngineConnClosed) proves the gate fired, not the closed
	// check, so ec.closed was still false
	n, werr := ec.Write(frameBytes(true, frame.OpBinary, false, []byte("late")))
	if werr != errCloseSent {
		t.Fatalf("Write after close = (%d, %v), want (0, %v)", n, werr, errCloseSent)
	}
	if n != 0 {
		t.Fatalf("Write after close reported %d bytes, want 0", n)
	}

	// Nothing may follow the close on the wire
	assertNoFrameAfterClose(t, conn)
}

// TestEngineNoFrameAfterBypassClose reproduces the concurrent shape of the bug:
// c.mu is held (a slow off-loop writer mid-encode), the loop hits a protocol
// error and takes the queueClose bypass, setting closeSent under wmu. A data
// frame then reaching the app write path's append point must be rejected, and
// the peer must never see a frame after the Close frame
func TestEngineNoFrameAfterBypassClose(t *testing.T) {
	h := &openCaptureHandler{open: make(chan *Conn, 1)}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	conn := dialRawWS(t, srv.URL)

	var sc *Conn
	select {
	case sc = <-h.open:
	case <-time.After(5 * time.Second):
		t.Fatal("HandleOpen not called within 5s")
	}
	if sc == nil {
		t.Fatal("HandleOpen received a nil *Conn")
	}
	ec := engineConnOf(t, sc)

	// Hold c.mu as a slow off-loop writer would, so the loop's close path fails
	// TryLock and takes queueClose, which commits closeSent under wmu
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// An unmasked client frame is a protocol error, driving handleParseErr -> close
	if _, err := conn.Write(frameBytes(true, frame.OpBinary, false, []byte("x"))); err != nil {
		t.Fatalf("write unmasked frame: %v", err)
	}

	// Reading the close frame synchronizes past queueClose: closeSent is now set
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		t.Fatalf("read close header: %v", err)
	}
	if op := frame.Opcode(hdr[0] & 0x0f); op != frame.OpClose {
		t.Fatalf("first frame opcode = %v, want close", op)
	}
	if n := int(hdr[1] & 0x7f); n > 0 {
		if _, err := io.ReadFull(conn, make([]byte, n)); err != nil {
			t.Fatalf("read close payload: %v", err)
		}
	}

	// A data frame at the wmu append the app write path funnels into after
	// checkWritable must be rejected once the bypass close has set closeSent
	if _, werr := ec.Write(frameBytes(true, frame.OpBinary, false, []byte("late"))); werr == nil {
		t.Fatal("Write after bypass close succeeded, want rejection")
	}

	// The peer must never see a frame after the Close frame
	assertNoFrameAfterClose(t, conn)
}

// assertNoFrameAfterClose fails if any further byte arrives on conn: a read
// timeout or EOF is the pass signal (no frame followed the Close frame)
func assertNoFrameAfterClose(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	extra := make([]byte, 1)
	n, rerr := conn.Read(extra)
	if n > 0 {
		t.Fatalf("unexpected byte after close (%#x) - frame appended past close?", extra[0])
	}
	if ne, ok := rerr.(net.Error); ok && ne.Timeout() {
		return
	}
	if rerr == io.EOF {
		return
	}
	t.Fatalf("unexpected read after close: %v", rerr)
}
