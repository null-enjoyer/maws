// Package autobahn is an in-process, Docker-free reproduction of the Autobahn
// WebSocket testsuite: it drives maws's echo servers (and, inverted, the maws
// client) with hand-built frames and asserts their exact close behaviour against
// the byte-level case catalog described in CASES.md.
package autobahn

import (
	"fmt"
	"strconv"
	"strings"
)

// acase is one entry in the Autobahn catalog: a single fuzz case identified by
// its dotted id together with the closure that drives and verifies it.
type acase struct {
	id        string                // dotted case id, e.g. "6.4.1"; the section number is parsed by sectionOf
	info      bool                  // informational: a deviation is logged but never fails the run
	heavy     bool                  // skipped under -short (large payloads or timing groups)
	declined  bool                  // the conformant outcome is the server declining the extension offer
	dialOffer string                // Sec-WebSocket-Extensions offer to send on the handshake ("" sends none)
	run       func(c *client) error // drives the case; a non-nil return is a conformance failure
}

// sectionOf extracts the leading section number from a dotted case id ("6.4.1" -> 6).
func sectionOf(id string) int {
	dot := strings.IndexByte(id, '.')
	if dot < 0 {
		dot = len(id)
	}
	n, _ := strconv.Atoi(id[:dot])
	return n
}

// vss is the UTF-8 encoding of the canonical "κόσμε" sample, reused as a
// known-good multi-byte payload (Autobahn case 6.2.4).
var vss = mustHex("cebae1bdb9cf83cebcceb5")

// allCases returns the full catalog in section order. Sections 8 and 11 have no
// cases; 12 and 13 are the permessage-deflate families defined in pmd.go.
func allCases() []acase {
	var cs []acase
	cs = append(cs, section1()...)
	cs = append(cs, section2()...)
	cs = append(cs, section3()...)
	cs = append(cs, section4()...)
	cs = append(cs, section5()...)
	cs = append(cs, section6()...)
	cs = append(cs, section7()...)
	cs = append(cs, section9()...)
	cs = append(cs, section10()...)
	cs = append(cs, section12()...)
	cs = append(cs, section13()...)
	return cs
}

// section1 covers framing of text (1.1.*) and binary (1.2.*) echoes across the
// payload sizes that straddle the 7/16/64-bit length-encoding boundaries.
func section1() []acase {
	sizes := []int{0, 125, 126, 127, 128, 65535, 65536}
	var cs []acase
	for i, n := range sizes {
		n := n
		cs = append(cs, acase{id: fmt.Sprintf("1.1.%d", i+1), run: func(c *client) error {
			p := repeat('*', n)
			return expectEcho(c, 0, opText, p, dataFrame(opText, p))
		}})
	}
	cs = append(cs, acase{id: "1.1.8", run: func(c *client) error {
		p := repeat('*', 65536)
		return expectEcho(c, 997, opText, p, dataFrame(opText, p))
	}})
	for i, n := range sizes {
		n := n
		cs = append(cs, acase{id: fmt.Sprintf("1.2.%d", i+1), run: func(c *client) error {
			p := repeat(0xFE, n)
			return expectEcho(c, 0, opBinary, p, dataFrame(opBinary, p))
		}})
	}
	cs = append(cs, acase{id: "1.2.8", run: func(c *client) error {
		p := repeat(0xFE, 65536)
		return expectEcho(c, 997, opBinary, p, dataFrame(opBinary, p))
	}})
	return cs
}

// section2 covers ping/pong handling (2.*): pong echoes, unsolicited pongs, and
// rejection of oversized control payloads.
func section2() []acase {
	return []acase{
		{id: "2.1", run: func(c *client) error {
			return expectPongs(c, 0, [][]byte{{}}, dataFrame(opPing, nil))
		}},
		{id: "2.2", run: func(c *client) error {
			p := []byte("Hello, world!")
			return expectPongs(c, 0, [][]byte{p}, dataFrame(opPing, p))
		}},
		{id: "2.3", run: func(c *client) error {
			p := mustHex("00fffefdfcfb00ff")
			return expectPongs(c, 0, [][]byte{p}, dataFrame(opPing, p))
		}},
		{id: "2.4", run: func(c *client) error {
			p := repeat(0xFE, 125)
			return expectPongs(c, 0, [][]byte{p}, dataFrame(opPing, p))
		}},
		{id: "2.5", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, dataFrame(opPing, repeat(0xFE, 126)))
		}},
		{id: "2.6", run: func(c *client) error {
			p := repeat(0xFE, 125)
			return expectPongs(c, 1, [][]byte{p}, dataFrame(opPing, p))
		}},
		{id: "2.7", run: func(c *client) error {
			return expectPongs(c, 0, nil, dataFrame(opPong, nil))
		}},
		{id: "2.8", run: func(c *client) error {
			return expectPongs(c, 0, nil, dataFrame(opPong, []byte("Unsolicited Pong Payload")))
		}},
		{id: "2.9", run: func(c *client) error {
			p := []byte("Ping Payload")
			return expectPongs(c, 0, [][]byte{p},
				dataFrame(opPong, []byte("Unsolicited Pong Payload")),
				dataFrame(opPing, p))
		}},
		{id: "2.10", run: func(c *client) error { return tenPings(c, 0) }},
		{id: "2.11", run: func(c *client) error { return tenPings(c, 1) }},
	}
}

// tenPings sends ten distinct pings and expects their payloads echoed back as
// pongs in order (cases 2.10/2.11). chop sets the TCP write chunk size.
func tenPings(c *client, chop int) error {
	var frames []rawFrame
	var want [][]byte
	for i := 0; i < 10; i++ {
		p := []byte(fmt.Sprintf("payload-%d", i))
		frames = append(frames, dataFrame(opPing, p))
		want = append(want, p)
	}
	return expectPongs(c, chop, want, frames...)
}

// section3 covers rejection of frames with reserved bits (RSV1/2/3) set (3.*).
func section3() []acase {
	rsvFrame := func(opcode byte, bits byte, payload []byte) rawFrame {
		f := dataFrame(opcode, payload)
		f.rsvFromBits(bits)
		return f
	}
	hello := []byte("Hello, world!")
	return []acase{
		{id: "3.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, rsvFrame(opText, 1, hello))
		}},
		{id: "3.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, true,
				dataFrame(opText, hello),
				rsvFrame(opText, 2, hello),
				dataFrame(opPing, []byte("payload")))
		}},
		{id: "3.3", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, true,
				dataFrame(opText, hello),
				rsvFrame(opText, 3, hello),
				dataFrame(opPing, []byte("payload")))
		}},
		{id: "3.4", run: func(c *client) error {
			return expectFail(c, 1, []int{1002}, true,
				dataFrame(opText, hello),
				rsvFrame(opText, 4, hello),
				dataFrame(opPing, []byte("payload")))
		}},
		{id: "3.5", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, rsvFrame(opBinary, 5, mustHex("00ff")))
		}},
		{id: "3.6", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, rsvFrame(opBinary, 6, mustHex("00ff")))
		}},
		{id: "3.7", run: func(c *client) error {
			f := closeFrame(1000, nil)
			f.rsvFromBits(7)
			return expectFail(c, 0, []int{1002}, false, f)
		}},
	}
}

// section4 covers rejection of reserved opcodes, both non-control (4.1.*) and
// control (4.2.*).
func section4() []acase {
	hello := []byte("Hello, world!")
	ping := dataFrame(opPing, []byte("payload"))
	return []acase{
		{id: "4.1.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, dataFrame(0x3, nil))
		}},
		{id: "4.1.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, dataFrame(0x4, hello))
		}},
		{id: "4.1.3", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, true,
				dataFrame(opText, hello), dataFrame(0x5, hello), ping)
		}},
		{id: "4.1.4", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, true,
				dataFrame(opText, hello), dataFrame(0x6, hello), ping)
		}},
		{id: "4.1.5", run: func(c *client) error {
			return expectFail(c, 1, []int{1002}, true,
				dataFrame(opText, hello), dataFrame(0x7, hello), ping)
		}},
		{id: "4.2.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, dataFrame(0xB, nil))
		}},
		{id: "4.2.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, dataFrame(0xC, hello))
		}},
		{id: "4.2.3", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, true,
				dataFrame(opText, hello), dataFrame(0xD, hello), ping)
		}},
		{id: "4.2.4", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, true,
				dataFrame(opText, hello), dataFrame(0xE, hello), ping)
		}},
		{id: "4.2.5", run: func(c *client) error {
			return expectFail(c, 1, []int{1002}, true,
				dataFrame(opText, hello), dataFrame(0xF, hello), ping)
		}},
	}
}

// frag, contFrame, and lastCont build the pieces of a fragmented message: a
// non-FIN initial data frame, a non-FIN continuation, and a final (FIN)
// continuation respectively.
func frag(opcode byte, payload []byte) rawFrame { return rawFrame{opcode: opcode, payload: payload} }
func contFrame(payload []byte) rawFrame         { return rawFrame{opcode: opCont, payload: payload} }
func lastCont(payload []byte) rawFrame          { return rawFrame{fin: true, opcode: opCont, payload: payload} }

// section5 covers fragmentation rules (5.*): fragmented control frames, missing
// or dangling continuations, and pings interleaved between fragments.
func section5() []acase {
	f1, f2 := []byte("fragment1"), []byte("fragment2")
	joined := []byte("fragment1fragment2")
	pingPayload := []byte("ping payload")

	echoSplit := func(c *client, chop int) error {
		return expectEcho(c, chop, opText, joined, frag(opText, f1), lastCont(f2))
	}
	pingInside := func(c *client, chop int) error {
		c.setDeadline(caseDeadline)
		frames := []rawFrame{frag(opText, f1), dataFrame(opPing, pingPayload), lastCont(f2)}
		cf := closeFrame(1000, nil)
		c.fireSend(chop, frames, &cf)
		res := c.collect()
		if res.timedOut {
			return fmt.Errorf("timed out")
		}
		if !res.closed || res.closeCode != 1000 {
			return fmt.Errorf("want clean 1000, got closed=%v code=%d", res.closed, res.closeCode)
		}
		ps := pongPayloads(res.frames)
		if len(ps) != 1 || string(ps[0]) != string(pingPayload) {
			return fmt.Errorf("want one pong %q, got %d pongs", pingPayload, len(ps))
		}
		_, data, err := reassemble(res.frames)
		if err != nil {
			return err
		}
		if string(data) != string(joined) {
			return fmt.Errorf("echo = %q, want %q", data, joined)
		}
		return nil
	}

	return []acase{
		{id: "5.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opPing, pingPayload), lastCont(f2))
		}},
		{id: "5.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opPong, pingPayload), lastCont(f2))
		}},
		{id: "5.3", run: func(c *client) error { return echoSplit(c, 0) }},
		{id: "5.4", run: func(c *client) error { return echoSplit(c, 0) }},
		{id: "5.5", run: func(c *client) error { return echoSplit(c, 1) }},
		{id: "5.6", run: func(c *client) error { return pingInside(c, 0) }},
		{id: "5.7", run: func(c *client) error { return pingInside(c, 0) }},
		{id: "5.8", run: func(c *client) error { return pingInside(c, 1) }},
		{id: "5.9", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				lastCont(f1), dataFrame(opText, f2))
		}},
		{id: "5.10", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				lastCont(f1), dataFrame(opText, f2))
		}},
		{id: "5.11", run: func(c *client) error {
			return expectFail(c, 1, []int{1002}, false,
				lastCont(f1), dataFrame(opText, f2))
		}},
		{id: "5.12", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				contFrame(f1), dataFrame(opText, f2))
		}},
		{id: "5.13", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				contFrame(f1), dataFrame(opText, f2))
		}},
		{id: "5.14", run: func(c *client) error {
			return expectFail(c, 1, []int{1002}, false,
				contFrame(f1), dataFrame(opText, f2))
		}},
		{id: "5.15", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opText, f1), lastCont(f2),
				contFrame([]byte("fragment3")), dataFrame(opText, []byte("fragment4")))
		}},
		{id: "5.16", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				contFrame(f1), frag(opText, f2), contFrame([]byte("fragment3")),
				contFrame(f1), frag(opText, f2), contFrame([]byte("fragment3")))
		}},
		{id: "5.17", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				lastCont(f1), frag(opText, f2), lastCont([]byte("fragment3")),
				lastCont(f1), frag(opText, f2), lastCont([]byte("fragment3")))
		}},
		{id: "5.18", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opText, f1), dataFrame(opText, f2))
		}},
		{id: "5.19", run: func(c *client) error { return section519(c, false) }},
		{id: "5.20", run: func(c *client) error { return section519(c, true) }},
	}
}

// section519 drives cases 5.19/5.20: a five-part fragmented text message with two
// pings interleaved between the fragments, expecting both pongs and the joined
// echo back.
func section519(c *client, sync bool) error {
	c.setDeadline(caseDeadline)
	p1 := []byte("pong1")
	p2 := []byte("pong2")
	frames := []rawFrame{
		frag(opText, []byte("fragment1")),
		contFrame([]byte("fragment2")),
		dataFrame(opPing, p1),
		contFrame([]byte("fragment3")),
		contFrame([]byte("fragment4")),
		dataFrame(opPing, p2),
		lastCont([]byte("fragment5")),
	}
	cf := closeFrame(1000, nil)
	c.fireSend(0, frames, &cf)
	res := c.collect()
	if res.timedOut {
		return fmt.Errorf("timed out")
	}
	if !res.closed || res.closeCode != 1000 {
		return fmt.Errorf("want clean 1000, got closed=%v code=%d", res.closed, res.closeCode)
	}
	ps := pongPayloads(res.frames)
	if len(ps) != 2 || string(ps[0]) != string(p1) || string(ps[1]) != string(p2) {
		return fmt.Errorf("want pongs [%q %q], got %d", p1, p2, len(ps))
	}
	_, data, err := reassemble(res.frames)
	if err != nil {
		return err
	}
	want := "fragment1fragment2fragment3fragment4fragment5"
	if string(data) != want {
		return fmt.Errorf("echo = %q, want %q", data, want)
	}
	return nil
}

// section6 covers UTF-8 validation of text payloads (6.*): well-formed sequences
// echo cleanly while malformed ones must fail with close code 1007.
func section6() []acase {
	var cs []acase

	validText := func(id string, payload []byte) acase {
		return acase{id: id, run: func(c *client) error {
			return expectEcho(c, 0, opText, payload, dataFrame(opText, payload))
		}}
	}
	validHex := func(id, h string) acase { return validText(id, mustHex(h)) }
	invalidHex := func(id, h string) acase {
		return acase{id: id, run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, mustHex(h)))
		}}
	}

	cs = append(cs,
		validText("6.1.1", nil),
		acase{id: "6.1.2", run: func(c *client) error {
			return expectEcho(c, 0, opText, nil, frag(opText, nil), contFrame(nil), lastCont(nil))
		}},
		acase{id: "6.1.3", run: func(c *client) error {
			mid := []byte("middle frame payload")
			return expectEcho(c, 0, opText, mid, frag(opText, nil), contFrame(mid), lastCont(nil))
		}},
	)

	p621 := mustHex("48656c6c6f2dc2b540c39fc3b6c3a4c3bcc3a0c3a12d5554462d382121")
	cs = append(cs,
		validText("6.2.1", p621),
		acase{id: "6.2.2", run: func(c *client) error {
			return expectEcho(c, 0, opText, p621,
				frag(opText, mustHex("48656c6c6f2dc2b540c39fc3b6c3a4")),
				lastCont(mustHex("c3bcc3a0c3a12d5554462d382121")))
		}},
		acase{id: "6.2.3", run: func(c *client) error {
			return expectEcho(c, 0, opText, p621, fragmentFrames(opText, p621, 1)...)
		}},
		acase{id: "6.2.4", run: func(c *client) error {
			return expectEcho(c, 0, opText, vss, fragmentFrames(opText, vss, 1)...)
		}},
	)

	p63 := mustHex("cebae1bdb9cf83cebcceb5" + "eda080" + "656469746564")
	cs = append(cs,
		acase{id: "6.3.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, p63))
		}},
		acase{id: "6.3.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, fragmentFrames(opText, p63, 1)...)
		}},
	)

	full64 := mustHex("cebae1bdb9cf83cebcceb5" + "f4908080" + "656469746564")
	cs = append(cs,
		acase{id: "6.4.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false,
				frag(opText, mustHex("cebae1bdb9cf83cebcceb5")),
				contFrame(mustHex("f4908080")),
				lastCont(mustHex("656469746564")))
		}},
		acase{id: "6.4.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false,
				frag(opText, full64[:12]),
				contFrame(full64[12:13]),
				lastCont(full64[13:]))
		}},
		acase{id: "6.4.3", run: func(c *client) error {
			return expectFail(c, 1, []int{1007}, false,
				frag(opText, mustHex("cebae1bdb9cf83cebcceb5")),
				contFrame(mustHex("f4908080")),
				lastCont(mustHex("656469746564")))
		}},
		acase{id: "6.4.4", run: func(c *client) error {
			return expectFail(c, 1, []int{1007}, false,
				frag(opText, full64[:12]),
				contFrame(full64[12:13]),
				lastCont(full64[13:]))
		}},
	)

	cs = append(cs,
		validHex("6.5.1", "68656c6c6f24776f726c64"),
		validHex("6.5.2", "68656c6c6fc2a2776f726c64"),
		validHex("6.5.3", "68656c6c6fe282ac776f726c64"),
		validHex("6.5.4", "68656c6c6ff0a4ada2776f726c64"),
		validHex("6.5.5", "cebae1bdb9cf83cebcceb5"),
	)

	prefixes := []struct {
		id    string
		h     string
		valid bool
	}{
		{"6.6.1", "ce", false},
		{"6.6.2", "ceba", true},
		{"6.6.3", "cebae1", false},
		{"6.6.4", "cebae1bd", false},
		{"6.6.5", "cebae1bdb9", true},
		{"6.6.6", "cebae1bdb9cf", false},
		{"6.6.7", "cebae1bdb9cf83", true},
		{"6.6.8", "cebae1bdb9cf83ce", false},
		{"6.6.9", "cebae1bdb9cf83cebc", true},
		{"6.6.10", "cebae1bdb9cf83cebcce", false},
		{"6.6.11", "cebae1bdb9cf83cebcceb5", true},
	}
	for _, p := range prefixes {
		if p.valid {
			cs = append(cs, validHex(p.id, p.h))
		} else {
			cs = append(cs, invalidHex(p.id, p.h))
		}
	}

	cs = append(cs,
		validHex("6.7.1", "00"),
		validHex("6.7.2", "c280"),
		validHex("6.7.3", "e0a080"),
		validHex("6.7.4", "f0908080"),
	)
	cs = append(cs,
		invalidHex("6.8.1", "f888808080"),
		invalidHex("6.8.2", "fc8480808080"),
	)
	cs = append(cs,
		validHex("6.9.1", "7f"),
		validHex("6.9.2", "dfbf"),
		validHex("6.9.3", "efbfbf"),
		validHex("6.9.4", "f48fbfbf"),
	)
	cs = append(cs,
		invalidHex("6.10.1", "f7bfbfbf"),
		invalidHex("6.10.2", "fbbfbfbfbf"),
		invalidHex("6.10.3", "fdbfbfbfbfbf"),
	)
	cs = append(cs,
		validHex("6.11.1", "ed9fbf"),
		validHex("6.11.2", "ee8080"),
		validHex("6.11.3", "efbfbd"),
		validHex("6.11.4", "f48fbfbf"),
		invalidHex("6.11.5", "f4908080"),
	)
	cs = append(cs,
		invalidHex("6.12.1", "80"),
		invalidHex("6.12.2", "bf"),
		invalidHex("6.12.3", "80bf"),
		invalidHex("6.12.4", "80bf80"),
		invalidHex("6.12.5", "80bf80bf"),
		invalidHex("6.12.6", "80bf80bf80"),
		invalidHex("6.12.7", "80bf80bf80bf"),
	)
	{
		var b []byte
		for x := 0x80; x <= 0xBE; x++ {
			b = append(b, byte(x))
		}
		cs = append(cs, acase{id: "6.12.8", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, b))
		}})
	}
	lonely := func(id string, lo, hi int) acase {
		var b []byte
		for x := lo; x <= hi; x++ {
			b = append(b, byte(x), 0x20)
		}
		return acase{id: id, run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, b))
		}}
	}
	cs = append(cs,
		lonely("6.13.1", 0xC0, 0xDE),
		lonely("6.13.2", 0xE0, 0xEE),
		lonely("6.13.3", 0xF0, 0xF6),
		lonely("6.13.4", 0xF8, 0xFA),
		invalidHex("6.13.5", "fc20"),
	)
	cs = append(cs,
		invalidHex("6.14.1", "c0"),
		invalidHex("6.14.2", "e080"),
		invalidHex("6.14.3", "f08080"),
		invalidHex("6.14.4", "f8808080"),
		invalidHex("6.14.5", "fc80808080"),
		invalidHex("6.14.6", "df"),
		invalidHex("6.14.7", "efbf"),
		invalidHex("6.14.8", "f7bfbf"),
		invalidHex("6.14.9", "fbbfbfbf"),
		invalidHex("6.14.10", "fdbfbfbfbf"),
	)
	cs = append(cs, invalidHex("6.15.1",
		"c0e080f08080f8808080fc80808080dfefbff7bfbffbbfbfbffdbfbfbfbf"))
	cs = append(cs,
		invalidHex("6.16.1", "fe"),
		invalidHex("6.16.2", "ff"),
		invalidHex("6.16.3", "fefeffff"),
	)
	cs = append(cs,
		invalidHex("6.17.1", "c0af"),
		invalidHex("6.17.2", "e080af"),
		invalidHex("6.17.3", "f08080af"),
		invalidHex("6.17.4", "f8808080af"),
		invalidHex("6.17.5", "fc80808080af"),
	)
	cs = append(cs,
		invalidHex("6.18.1", "c1bf"),
		invalidHex("6.18.2", "e09fbf"),
		invalidHex("6.18.3", "f08fbfbf"),
		invalidHex("6.18.4", "f887bfbfbf"),
		invalidHex("6.18.5", "fc83bfbfbfbf"),
	)
	cs = append(cs,
		invalidHex("6.19.1", "c080"),
		invalidHex("6.19.2", "e08080"),
		invalidHex("6.19.3", "f0808080"),
		invalidHex("6.19.4", "f880808080"),
		invalidHex("6.19.5", "fc8080808080"),
	)
	cs = append(cs,
		invalidHex("6.20.1", "eda080"),
		invalidHex("6.20.2", "edadbf"),
		invalidHex("6.20.3", "edae80"),
		invalidHex("6.20.4", "edafbf"),
		invalidHex("6.20.5", "edb080"),
		invalidHex("6.20.6", "edbe80"),
		invalidHex("6.20.7", "edbfbf"),
	)
	cs = append(cs,
		invalidHex("6.21.1", "eda080edb080"),
		invalidHex("6.21.2", "eda080edbfbf"),
		invalidHex("6.21.3", "edadbfedb080"),
		invalidHex("6.21.4", "edadbfedbfbf"),
		invalidHex("6.21.5", "edae80edb080"),
		invalidHex("6.21.6", "edae80edbfbf"),
		invalidHex("6.21.7", "edafbfedb080"),
		invalidHex("6.21.8", "edafbfedbfbf"),
	)
	nonchars := strings.Fields(`efbfbe efbfbf f09fbfbe f09fbfbf f0afbfbe f0afbfbf
		f0bfbfbe f0bfbfbf f18fbfbe f18fbfbf f19fbfbe f19fbfbf f1afbfbe f1afbfbf
		f1bfbfbe f1bfbfbf f28fbfbe f28fbfbf f29fbfbe f29fbfbf f2afbfbe f2afbfbf
		f2bfbfbe f2bfbfbf f38fbfbe f38fbfbf f39fbfbe f39fbfbf f3afbfbe f3afbfbf
		f3bfbfbe f3bfbfbf f48fbfbe f48fbfbf`)
	for i, h := range nonchars {
		cs = append(cs, validHex(fmt.Sprintf("6.22.%d", i+1), h))
	}
	specials := strings.Fields(`efbfb9 efbfba efbfbb efbfbc efbfbd efbfbe efbfbf`)
	for i, h := range specials {
		cs = append(cs, validHex(fmt.Sprintf("6.23.%d", i+1), h))
	}

	return cs
}

// section7 covers the close handshake (7.*): clean closes, the full range of
// valid and invalid close codes, and malformed close payloads.
func section7() []acase {
	var cs []acase

	cs = append(cs,
		acase{id: "7.1.1", run: func(c *client) error {
			p := []byte("Hello World!")
			return expectEcho(c, 0, opText, p, dataFrame(opText, p))
		}},
		acase{id: "7.1.2", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil), closeFrame(-1, nil))
		}},
		acase{id: "7.1.3", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil), dataFrame(opPing, []byte("payload")))
		}},
		acase{id: "7.1.4", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil), dataFrame(opText, []byte("BAsd7&jh23")))
		}},
		acase{id: "7.1.5", run: func(c *client) error {
			return expectCleanClose(c, []int{1000},
				frag(opText, []byte("fragment1")), closeFrame(1000, nil), lastCont([]byte("fragment2")))
		}},
		acase{id: "7.1.6", info: true, run: func(c *client) error {
			return exercise(c,
				dataFrame(opText, repeat('*', 256<<10)),
				dataFrame(opText, []byte("Hello World!")),
				closeFrame(1000, nil),
				dataFrame(opPing, []byte("payload")))
		}},
	)

	cs = append(cs,
		acase{id: "7.3.1", run: func(c *client) error {
			return expectCleanClose(c, []int{1005, 1000}, closeFrame(-1, nil))
		}},
		acase{id: "7.3.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, rawFrame{fin: true, opcode: opClose, payload: []byte{0x00}})
		}},
		acase{id: "7.3.3", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil))
		}},
		acase{id: "7.3.4", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, []byte("Hello World!")))
		}},
		acase{id: "7.3.5", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, repeat('*', 123)))
		}},
		acase{id: "7.3.6", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, closeFrame(1000, repeat('*', 124)))
		}},
	)

	cs = append(cs, acase{id: "7.5.1", run: func(c *client) error {
		reason := mustHex("cebae1bdb9cf83cebcceb5" + "eda080" + "656469746564")
		return expectFail(c, 0, []int{1002, 1007}, false, closeFrame(1000, reason))
	}})

	validCodes := []int{1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 3000, 3999, 4000, 4999}
	for i, code := range validCodes {
		code := code
		cs = append(cs, acase{id: fmt.Sprintf("7.7.%d", i+1), run: func(c *client) error {
			return expectCleanClose(c, []int{code, 1000}, closeFrame(code, nil))
		}})
	}

	invalidCodes := []int{0, 999, 1004, 1005, 1006, 1016, 1100, 2000, 2999}
	for i, code := range invalidCodes {
		code := code
		cs = append(cs, acase{id: fmt.Sprintf("7.9.%d", i+1), run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, closeFrame(code, nil))
		}})
	}

	cs = append(cs,
		acase{id: "7.13.1", info: true, run: func(c *client) error {
			return exercise(c, closeFrame(5000, nil))
		}},
		acase{id: "7.13.2", info: true, run: func(c *client) error {
			return exercise(c, closeFrame(65535, nil))
		}},
	)

	return cs
}

// section9 covers performance and limit echoes (9.*): large messages, the
// fragment-size and chop-size ladders, and the 9.7/9.8 round-trip timing groups.
func section9() []acase {
	var cs []acase
	textPat := []byte("BAsd7&jh23")
	binPat := mustHex("00fe23faf0")

	ladder := []struct {
		n     int
		heavy bool
	}{
		{64 << 10, false}, {256 << 10, false}, {1 << 20, false},
		{4 << 20, false}, {8 << 20, true}, {16 << 20, true},
	}
	for i, s := range ladder {
		s := s
		cs = append(cs, acase{id: fmt.Sprintf("9.1.%d", i+1), heavy: s.heavy, run: func(c *client) error {
			p := tile(textPat, s.n)
			return expectEcho(c, 0, opText, p, dataFrame(opText, p))
		}})
	}
	for i, s := range ladder {
		s := s
		cs = append(cs, acase{id: fmt.Sprintf("9.2.%d", i+1), heavy: s.heavy, run: func(c *client) error {
			p := tile(binPat, s.n)
			return expectEcho(c, 0, opBinary, p, dataFrame(opBinary, p))
		}})
	}

	fragSizes := []int{64, 256, 1 << 10, 4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20}
	for i, fs := range fragSizes {
		fs := fs
		cs = append(cs, acase{id: fmt.Sprintf("9.3.%d", i+1), run: func(c *client) error {
			p := repeat('*', 4<<20)
			return expectEcho(c, 0, opText, p, fragmentFrames(opText, p, fs)...)
		}})
	}
	for i, fs := range fragSizes {
		fs := fs
		cs = append(cs, acase{id: fmt.Sprintf("9.4.%d", i+1), run: func(c *client) error {
			p := repeat(0xFE, 4<<20)
			return expectEcho(c, 0, opBinary, p, fragmentFrames(opBinary, p, fs)...)
		}})
	}

	chopSizes := []int{64, 128, 256, 512, 1024, 2048}
	for i, ch := range chopSizes {
		ch := ch
		cs = append(cs, acase{id: fmt.Sprintf("9.5.%d", i+1), run: func(c *client) error {
			p := repeat('*', 1<<20)
			return expectEcho(c, ch, opText, p, dataFrame(opText, p))
		}})
	}
	for i, ch := range chopSizes {
		ch := ch
		cs = append(cs, acase{id: fmt.Sprintf("9.6.%d", i+1), run: func(c *client) error {
			p := repeat(0xFE, 1<<20)
			return expectEcho(c, ch, opBinary, p, dataFrame(opBinary, p))
		}})
	}

	rt := []struct{ length, count int }{
		{0, 1000}, {16, 1000}, {64, 1000}, {256, 1000}, {1024, 1000}, {4096, 1000},
	}
	for i, r := range rt {
		r := r
		cs = append(cs, acase{id: fmt.Sprintf("9.7.%d", i+1), info: true, heavy: true, run: func(c *client) error {
			return roundtrip(c, opText, '*', r.length, r.count)
		}})
		cs = append(cs, acase{id: fmt.Sprintf("9.8.%d", i+1), info: true, heavy: true, run: func(c *client) error {
			return roundtrip(c, opBinary, 0xFE, r.length, r.count)
		}})
	}

	return cs
}

// roundtrip is the 9.7/9.8 timing driver: it sends count messages of the given
// length and reads each echo back. Any failure returns nil (not an error)
// because these cases are informational and must never fail the run; the loop
// simply stops early.
func roundtrip(c *client, opcode byte, fill byte, length, count int) error {
	c.setDeadline(caseDeadline)
	payload := repeat(fill, length)
	for i := 0; i < count; i++ {
		if err := c.send(dataFrame(opcode, payload), 0); err != nil {
			return nil
		}
		msg, err := c.readMessageEcho()
		if err != nil {
			return nil
		}
		if len(msg) != length {
			return nil
		}
	}
	_ = c.send(closeFrame(1000, nil), 0)
	_ = c.collect()
	return nil
}

// readMessageEcho reads frames until a complete data message (FIN) is assembled,
// skipping any interleaved ping/pong control frames.
func (c *client) readMessageEcho() ([]byte, error) {
	var buf []byte
	for {
		f, err := c.readFrame()
		if err != nil {
			return buf, err
		}
		switch f.opcode {
		case opText, opBinary, opCont:
			buf = append(buf, f.payload...)
			if f.fin {
				return buf, nil
			}
		case opPing, opPong:
		case opClose:
			return buf, fmt.Errorf("unexpected close")
		}
	}
}

// section10 covers auto-fragmentation of a large echo (10.1.1).
func section10() []acase {
	return []acase{
		{id: "10.1.1", run: func(c *client) error {
			p := repeat('*', 65536)
			return expectEcho(c, 0, opText, p, fragmentFrames(opText, p, 1300)...)
		}},
	}
}
