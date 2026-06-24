package autobahn

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	ws "github.com/null-enjoyer/maws"
)

// TestAutobahnClient is the CLIENT-direction conformance gate: the maws client
// runtime (ws.Dialer) is the system under test, driven by the SAME §1-10 + §12
// case catalog as the server gate but with the roles inverted — a raw RFC 6455
// SERVER peer (acceptPeer) plays each case, sending UNMASKED frames, while the
// maws client echoes them (masked). The shared read/write state machine means
// most protocol behaviour is identical to the server gate; this gate proves the
// client-specific paths end-to-end: the client handshake, outbound masking (data,
// fragmented, control, compressed), and the client's close handshake against the
// full malformed-frame catalog.
//
// §13 (permessage-deflate parameter NEGOTIATION, 126 cases) is excluded: it
// fuzzes the OFFER a peer sends, but the maws client emits a single fixed offer
// (permessage-deflate; server_no_context_takeover; client_no_context_takeover),
// so there is no client-side offer matrix to drive. The client's handling of the
// server's RESPONSE is covered by httphead.AcceptDeflateResponse unit tests.
//
// Heavy cases (§9 multi-MiB echoes / timing) are skipped under -short.
func TestAutobahnClient(t *testing.T) {
	runAutobahnClientCatalog(t, "Go-native, client Dialer")
}

// runAutobahnClientCatalog runs every non-§13 case against the maws client and
// prints the per-section summary, mirroring runAutobahnCatalog's accounting so the
// client direction is held to the same 0-fail bar.
func runAutobahnClientCatalog(t *testing.T, title string) {
	var cases []acase
	excluded13 := 0
	for _, cs := range allCases() {
		if sectionOf(cs.id) == 13 {
			excluded13++
			continue
		}
		cases = append(cases, cs)
	}
	t.Logf("excluding §13 (%d permessage-deflate negotiation cases): client emits a single fixed offer; "+
		"response handling is covered by httphead.AcceptDeflateResponse unit tests", excluded13)

	type tally struct{ pass, decl, fail, info, skip, total int }
	sections := map[int]*tally{}
	order := []int{}
	get := func(sec int) *tally {
		tl := sections[sec]
		if tl == nil {
			tl = &tally{}
			sections[sec] = tl
			order = append(order, sec)
		}
		return tl
	}

	var failures []string

	for _, cs := range cases {
		cs := cs
		sec := sectionOf(cs.id)
		tl := get(sec)
		tl.total++

		if cs.heavy && testing.Short() {
			tl.skip++
			continue
		}

		ok := t.Run(cs.id, func(t *testing.T) {
			runErr := runClientCase(t, cs)
			if runErr != nil {
				if cs.info {
					t.Logf("INFORMATIONAL deviation (not a failure): %v", runErr)
					return
				}
				t.Error(runErr)
			}
		})

		switch {
		case cs.info:
			tl.info++
		case !ok:
			tl.fail++
			failures = append(failures, cs.id)
		case cs.declined:
			tl.decl++
		default:
			tl.pass++
		}
	}

	sort.Ints(order)

	var gPass, gDecl, gFail, gInfo, gSkip, gTotal int
	t.Log("")
	t.Logf("=== Autobahn CLIENT conformance summary (%s, §1-12) ===", title)
	t.Logf("%-8s %6s %6s %6s %6s %6s %6s", "section", "pass", "decl", "fail", "info", "skip", "total")
	for _, sec := range order {
		tl := sections[sec]
		t.Logf("§%-7d %6d %6d %6d %6d %6d %6d", sec, tl.pass, tl.decl, tl.fail, tl.info, tl.skip, tl.total)
		gPass += tl.pass
		gDecl += tl.decl
		gFail += tl.fail
		gInfo += tl.info
		gSkip += tl.skip
		gTotal += tl.total
	}
	t.Logf("%-8s %6d %6d %6d %6d %6d %6d", "TOTAL", gPass, gDecl, gFail, gInfo, gSkip, gTotal)
	t.Logf("pass: %d; fail: %d; informational: %d; skipped(heavy): %d", gPass, gFail, gInfo, gSkip)

	if gFail > 0 {
		t.Errorf("FAILED cases: %v", failures)
	}
}

// runClientCase establishes one fresh connection — the maws client (ws.Dialer)
// dialing a raw fuzzingserver peer — runs the maws client's echo loop as the SUT,
// drives the case from the peer (server) side, and returns the conformance error
// (nil on pass). Infrastructure failures fail the subtest via t.Fatalf.
func runClientCase(t *testing.T, cs acase) (runErr error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	// Accept + server handshake runs concurrently with the client Dial below.
	type accepted struct {
		p   *client
		err error
	}
	accCh := make(chan accepted, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			accCh <- accepted{err: err}
			return
		}
		p, err := acceptPeer(nc, cs.dialOffer != "")
		accCh <- accepted{p: p, err: err}
	}()

	d := &ws.Dialer{
		MaxMessageSize:   64 << 20,
		Compression:      cs.dialOffer != "",
		HandshakeTimeout: 5 * time.Second,
	}
	sut, _, err := d.Dial(context.Background(), "ws://"+ln.Addr().String())
	if err != nil {
		t.Fatalf("maws client dial: %v", err)
	}
	defer sut.CloseNow()

	a := <-accCh
	if a.err != nil {
		t.Fatalf("peer accept/handshake: %v", a.err)
	}
	peer := a.p

	// The SUT: run the maws client's echo loop until the peer tears the
	// connection down (clean close or protocol failure).
	done := make(chan struct{})
	go func() {
		defer close(done)
		clientEchoLoop(sut)
	}()

	runErr = func() (e error) {
		defer func() {
			if r := recover(); r != nil {
				e = fmt.Errorf("panic: %v", r)
			}
		}()
		return cs.run(peer)
	}()

	// Closing the peer's transport unblocks the SUT echo loop (EOF), which then
	// drains and returns; wait for it so there is no goroutine leak.
	_ = peer.Close()
	<-done
	return runErr
}

// acceptPeer plays the raw RFC 6455 SERVER side of the handshake over an accepted
// connection: it reads the maws client's GET, validates it, and replies 101 with
// the derived Sec-WebSocket-Accept, negotiating permessage-deflate (the no-context-
// takeover offer the client sends) when compress is set. The returned *client is in
// fuzzingserver mode (maskSends=false), ready to drive a case from the server side.
func acceptPeer(nc net.Conn, compress bool) (*client, error) {
	c := &client{conn: nc, br: bufio.NewReaderSize(nc, 1<<16), maskSends: false}
	req, err := http.ReadRequest(c.br)
	if err != nil {
		return nil, fmt.Errorf("read client handshake: %w", err)
	}
	if !strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
		return nil, fmt.Errorf("client Upgrade = %q", req.Header.Get("Upgrade"))
	}
	key := req.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		return nil, fmt.Errorf("client sent no Sec-WebSocket-Key")
	}

	var extLine string
	if compress {
		if !strings.Contains(req.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate") {
			return nil, fmt.Errorf("client did not offer permessage-deflate (ext %q)", req.Header.Get("Sec-WebSocket-Extensions"))
		}
		extLine = "Sec-WebSocket-Extensions: " + stdDeflateOffer + "\r\n"
		c.compressed = true
		c.acceptedExt = stdDeflateOffer
	}

	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + computeAccept(key) + "\r\n" +
		extLine +
		"\r\n"
	if _, err := nc.Write([]byte(resp)); err != nil {
		return nil, fmt.Errorf("write 101: %w", err)
	}
	return c, nil
}

// clientEchoLoop runs the maws client as the echo SUT, mirroring the server
// gate's echoHandler: NextReader -> NextWriter via io.Copy. On a peer close or a
// protocol failure the loop ends and drains queued bytes so the client's own Close
// frame is delivered over a clean FIN (the same transport-teardown nicety the
// server echo handler uses), not raced by an RST.
func clientEchoLoop(c *ws.Conn) {
	c.SetReadLimit(64 << 20)
	for {
		typ, rdr, err := c.NextReader()
		if err != nil {
			break
		}
		wtr, err := c.NextWriter(typ)
		if err != nil {
			break
		}
		if _, err := io.Copy(wtr, rdr); err != nil {
			break
		}
		if err := wtr.Close(); err != nil {
			break
		}
	}
	nc := c.NetConn()
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, nc)
}
