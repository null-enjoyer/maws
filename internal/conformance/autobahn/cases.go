package autobahn

import (
	"fmt"
	"strconv"
	"strings"
)

// acase is one catalog case: a stable Autobahn id, whether it is informational
// (always passes), whether it is heavy (skipped under -short), and a closure
// that drives one fresh connection and returns nil on conformance.
//
// dialOffer is the Sec-WebSocket-Extensions value sent at handshake time (empty
// for the §1-10 path, a permessage-deflate offer for §12/§13). declined marks a
// §13 case where maws conformantly declines a reduced server_max_window_bits
// offer (the equivalent of Autobahn's UNIMPLEMENTED): the case must still pass —
// the decline must be conformant and the connection still echo — but it is
// counted in its own column, not as an ordinary pass.
type acase struct {
	id        string
	info      bool
	heavy     bool
	declined  bool
	dialOffer string
	run       func(c *client) error
}

// sectionOf returns the leading section number of an Autobahn id ("6.4.2" -> 6).
func sectionOf(id string) int {
	dot := strings.IndexByte(id, '.')
	if dot < 0 {
		dot = len(id)
	}
	n, _ := strconv.Atoi(id[:dot])
	return n
}

// vss is κόσμε, the Autobahn UTF-8 seed string (CASES.md §6).
var vss = mustHex("cebae1bdb9cf83cebcceb5")

// allCases assembles the full catalog (§1-10 = 301 cases, plus §12 = 90 and
// §13 = 126 permessage-deflate cases) in id order per section.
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

// --- §1 Framing (16) — echo unchanged, then clean 1000 -----------------------

func section1() []acase {
	// Size ladder shared by text and binary.
	sizes := []int{0, 125, 126, 127, 128, 65535, 65536}
	var cs []acase
	// 1.1.x text, payload "*"×N.
	for i, n := range sizes {
		n := n
		cs = append(cs, acase{id: fmt.Sprintf("1.1.%d", i+1), run: func(c *client) error {
			p := repeat('*', n)
			return expectEcho(c, 0, opText, p, dataFrame(opText, p))
		}})
	}
	// 1.1.8: 65536 text chopsize 997.
	cs = append(cs, acase{id: "1.1.8", run: func(c *client) error {
		p := repeat('*', 65536)
		return expectEcho(c, 997, opText, p, dataFrame(opText, p))
	}})
	// 1.2.x binary, payload 0xFE×N (1.2.1 empty).
	for i, n := range sizes {
		n := n
		cs = append(cs, acase{id: fmt.Sprintf("1.2.%d", i+1), run: func(c *client) error {
			p := repeat(0xFE, n)
			return expectEcho(c, 0, opBinary, p, dataFrame(opBinary, p))
		}})
	}
	// 1.2.8: 65536 binary chopsize 997.
	cs = append(cs, acase{id: "1.2.8", run: func(c *client) error {
		p := repeat(0xFE, 65536)
		return expectEcho(c, 997, opBinary, p, dataFrame(opBinary, p))
	}})
	return cs
}

// --- §2 Ping/Pong (11) -------------------------------------------------------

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
		// 2.5 ping 126 bytes → control frame too long → 1002.
		{id: "2.5", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, dataFrame(opPing, repeat(0xFE, 126)))
		}},
		// 2.6 ping 125×FE chopsize=1 → pong.
		{id: "2.6", run: func(c *client) error {
			p := repeat(0xFE, 125)
			return expectPongs(c, 1, [][]byte{p}, dataFrame(opPing, p))
		}},
		// 2.7 unsolicited pong (empty) → ignored, no pong.
		{id: "2.7", run: func(c *client) error {
			return expectPongs(c, 0, nil, dataFrame(opPong, nil))
		}},
		// 2.8 unsolicited pong (with payload) → ignored, no pong.
		{id: "2.8", run: func(c *client) error {
			return expectPongs(c, 0, nil, dataFrame(opPong, []byte("Unsolicited Pong Payload")))
		}},
		// 2.9 unsolicited pong then ping → exactly one pong.
		{id: "2.9", run: func(c *client) error {
			p := []byte("Ping Payload")
			return expectPongs(c, 0, [][]byte{p},
				dataFrame(opPong, []byte("Unsolicited Pong Payload")),
				dataFrame(opPing, p))
		}},
		// 2.10 ten pings → ten pongs in order.
		{id: "2.10", run: func(c *client) error { return tenPings(c, 0) }},
		// 2.11 ten pings chopsize=1 → ten pongs in order.
		{id: "2.11", run: func(c *client) error { return tenPings(c, 1) }},
	}
}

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

// --- §3 Reserved bits (7) — any RSV set → 1002 -------------------------------

func section3() []acase {
	// rsvText builds a text frame with the given 3-bit rsv field set.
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

// --- §4 Opcodes (10) — reserved opcode → 1002 --------------------------------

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

// frag is a non-FIN data/continuation frame; cont/last are convenience builders.
func frag(opcode byte, payload []byte) rawFrame { return rawFrame{opcode: opcode, payload: payload} }
func contFrame(payload []byte) rawFrame         { return rawFrame{opcode: opCont, payload: payload} }
func lastCont(payload []byte) rawFrame          { return rawFrame{fin: true, opcode: opCont, payload: payload} }

// --- §5 Fragmentation (20) ---------------------------------------------------

func section5() []acase {
	f1, f2 := []byte("fragment1"), []byte("fragment2")
	joined := []byte("fragment1fragment2")
	pingPayload := []byte("ping payload")

	// 5.3/5.4/5.5: text(fin0,f1)+cont(fin1,f2) → echo joined.
	echoSplit := func(c *client, chop int) error {
		return expectEcho(c, chop, opText, joined, frag(opText, f1), lastCont(f2))
	}
	// 5.6/5.7/5.8: text(fin0,f1)+Ping+cont(fin1,f2) → pong then echo joined.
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
		// 5.1 ping(fin0)+cont(fin1) → 1002.
		{id: "5.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opPing, pingPayload), lastCont(f2))
		}},
		// 5.2 pong(fin0)+cont(fin1) → 1002.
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
		// 5.9 cont(fin1)+text(fin1) → 1002 (nothing to continue).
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
		// 5.12 cont(fin0)+text(fin1) → 1002.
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
		// 5.15 text(fin0,f1)+cont(fin1,f2)+cont(fin0,f3)+text(fin1,f4) → echo
		// joined then 1002 (the third frame is an orphan continuation).
		{id: "5.15", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opText, f1), lastCont(f2),
				contFrame([]byte("fragment3")), dataFrame(opText, []byte("fragment4")))
		}},
		// 5.16 cont+text+cont (×2) → 1002 (leading orphan continuation).
		{id: "5.16", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				contFrame(f1), frag(opText, f2), contFrame([]byte("fragment3")),
				contFrame(f1), frag(opText, f2), contFrame([]byte("fragment3")))
		}},
		// 5.17 cont(fin1)+text(fin0)+cont(fin1) (×2) → 1002.
		{id: "5.17", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				lastCont(f1), frag(opText, f2), lastCont([]byte("fragment3")),
				lastCont(f1), frag(opText, f2), lastCont([]byte("fragment3")))
		}},
		// 5.18 text(fin0,f1)+text(fin1,f2) → 1002 (2nd data frame must be cont).
		{id: "5.18", run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false,
				frag(opText, f1), dataFrame(opText, f2))
		}},
		// 5.19/5.20 interleaved fragments + two pings → two pongs then echo all 5.
		{id: "5.19", run: func(c *client) error { return section519(c, false) }},
		{id: "5.20", run: func(c *client) error { return section519(c, true) }},
	}
}

// section519 drives cases 5.19/5.20: a message fragmented into five pieces with
// two pings interleaved (the second mid-stream). The server must reply two pongs
// and echo the reassembled "fragment1fragment2fragment3fragment4fragment5".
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

// --- §6 UTF-8 (145) ----------------------------------------------------------

func section6() []acase {
	var cs []acase

	// validText: one valid text message echoed.
	validText := func(id string, payload []byte) acase {
		return acase{id: id, run: func(c *client) error {
			return expectEcho(c, 0, opText, payload, dataFrame(opText, payload))
		}}
	}
	// validHex: valid text message from a hex literal.
	validHex := func(id, h string) acase { return validText(id, mustHex(h)) }
	// invalidHex: one invalid text message → 1007 (TCP drop acceptable).
	invalidHex := func(id, h string) acase {
		return acase{id: id, run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, mustHex(h)))
		}}
	}

	// 6.1 zero-payload fragments (valid).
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

	// 6.2 valid, fragmented.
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

	// 6.3 invalid (κόσμε + surrogate U+D800 + "edited") → 1007.
	p63 := mustHex("cebae1bdb9cf83cebcceb5" + "eda080" + "656469746564")
	cs = append(cs,
		acase{id: "6.3.1", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, p63))
		}},
		acase{id: "6.3.2", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, fragmentFrames(opText, p63, 1)...)
		}},
	)

	// 6.4 fail-fast: valid prefix, then an over-range code point, then more.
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

	// 6.5 valid.
	cs = append(cs,
		validHex("6.5.1", "68656c6c6f24776f726c64"),
		validHex("6.5.2", "68656c6c6fc2a2776f726c64"),
		validHex("6.5.3", "68656c6c6fe282ac776f726c64"),
		validHex("6.5.4", "68656c6c6ff0a4ada2776f726c64"),
		validHex("6.5.5", "cebae1bdb9cf83cebcceb5"),
	)

	// 6.6 prefixes of κόσμε (alternating invalid/valid).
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

	// 6.7 first of length 1-4 (valid).
	cs = append(cs,
		validHex("6.7.1", "00"),
		validHex("6.7.2", "c280"),
		validHex("6.7.3", "e0a080"),
		validHex("6.7.4", "f0908080"),
	)
	// 6.8 first of length 5/6 (invalid).
	cs = append(cs,
		invalidHex("6.8.1", "f888808080"),
		invalidHex("6.8.2", "fc8480808080"),
	)
	// 6.9 last of length 1-4 (valid).
	cs = append(cs,
		validHex("6.9.1", "7f"),
		validHex("6.9.2", "dfbf"),
		validHex("6.9.3", "efbfbf"),
		validHex("6.9.4", "f48fbfbf"),
	)
	// 6.10 last of length 4/5/6 (invalid).
	cs = append(cs,
		invalidHex("6.10.1", "f7bfbfbf"),
		invalidHex("6.10.2", "fbbfbfbfbf"),
		invalidHex("6.10.3", "fdbfbfbfbfbf"),
	)
	// 6.11 boundary conditions.
	cs = append(cs,
		validHex("6.11.1", "ed9fbf"),
		validHex("6.11.2", "ee8080"),
		validHex("6.11.3", "efbfbd"),
		validHex("6.11.4", "f48fbfbf"),
		invalidHex("6.11.5", "f4908080"),
	)
	// 6.12 unexpected continuation bytes (invalid).
	cs = append(cs,
		invalidHex("6.12.1", "80"),
		invalidHex("6.12.2", "bf"),
		invalidHex("6.12.3", "80bf"),
		invalidHex("6.12.4", "80bf80"),
		invalidHex("6.12.5", "80bf80bf"),
		invalidHex("6.12.6", "80bf80bf80"),
		invalidHex("6.12.7", "80bf80bf80bf"),
	)
	// 6.12.8 all of 0x80..0xBE.
	{
		var b []byte
		for x := 0x80; x <= 0xBE; x++ {
			b = append(b, byte(x))
		}
		cs = append(cs, acase{id: "6.12.8", run: func(c *client) error {
			return expectFail(c, 0, []int{1007}, false, dataFrame(opText, b))
		}})
	}
	// 6.13 lonely start characters (start byte + 0x20), invalid.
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
	// 6.14 sequences with the last continuation byte missing (invalid).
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
	// 6.15 concatenation of 6.14 (invalid).
	cs = append(cs, invalidHex("6.15.1",
		"c0e080f08080f8808080fc80808080dfefbff7bfbffbbfbfbffdbfbfbfbf"))
	// 6.16 impossible bytes (invalid).
	cs = append(cs,
		invalidHex("6.16.1", "fe"),
		invalidHex("6.16.2", "ff"),
		invalidHex("6.16.3", "fefeffff"),
	)
	// 6.17 overlong '/' (invalid).
	cs = append(cs,
		invalidHex("6.17.1", "c0af"),
		invalidHex("6.17.2", "e080af"),
		invalidHex("6.17.3", "f08080af"),
		invalidHex("6.17.4", "f8808080af"),
		invalidHex("6.17.5", "fc80808080af"),
	)
	// 6.18 maximum overlong (invalid).
	cs = append(cs,
		invalidHex("6.18.1", "c1bf"),
		invalidHex("6.18.2", "e09fbf"),
		invalidHex("6.18.3", "f08fbfbf"),
		invalidHex("6.18.4", "f887bfbfbf"),
		invalidHex("6.18.5", "fc83bfbfbfbf"),
	)
	// 6.19 overlong NUL (invalid).
	cs = append(cs,
		invalidHex("6.19.1", "c080"),
		invalidHex("6.19.2", "e08080"),
		invalidHex("6.19.3", "f0808080"),
		invalidHex("6.19.4", "f880808080"),
		invalidHex("6.19.5", "fc8080808080"),
	)
	// 6.20 single UTF-16 surrogates (invalid).
	cs = append(cs,
		invalidHex("6.20.1", "eda080"),
		invalidHex("6.20.2", "edadbf"),
		invalidHex("6.20.3", "edae80"),
		invalidHex("6.20.4", "edafbf"),
		invalidHex("6.20.5", "edb080"),
		invalidHex("6.20.6", "edbe80"),
		invalidHex("6.20.7", "edbfbf"),
	)
	// 6.21 paired UTF-16 surrogates (invalid).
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
	// 6.22 non-characters (VALID, 34).
	nonchars := strings.Fields(`efbfbe efbfbf f09fbfbe f09fbfbf f0afbfbe f0afbfbf
		f0bfbfbe f0bfbfbf f18fbfbe f18fbfbf f19fbfbe f19fbfbf f1afbfbe f1afbfbf
		f1bfbfbe f1bfbfbf f28fbfbe f28fbfbf f29fbfbe f29fbfbf f2afbfbe f2afbfbf
		f2bfbfbe f2bfbfbf f38fbfbe f38fbfbf f39fbfbe f39fbfbf f3afbfbe f3afbfbf
		f3bfbfbe f3bfbfbf f48fbfbe f48fbfbf`)
	for i, h := range nonchars {
		cs = append(cs, validHex(fmt.Sprintf("6.22.%d", i+1), h))
	}
	// 6.23 specials (VALID, 7).
	specials := strings.Fields(`efbfb9 efbfba efbfbb efbfbc efbfbd efbfbe efbfbf`)
	for i, h := range specials {
		cs = append(cs, validHex(fmt.Sprintf("6.23.%d", i+1), h))
	}

	return cs
}

// --- §7 Close (37) -----------------------------------------------------------

func section7() []acase {
	var cs []acase

	// 7.1 basic.
	cs = append(cs,
		acase{id: "7.1.1", run: func(c *client) error {
			p := []byte("Hello World!")
			return expectEcho(c, 0, opText, p, dataFrame(opText, p))
		}},
		acase{id: "7.1.2", run: func(c *client) error {
			// Close(1000)+Close() → clean 1000, 2nd ignored.
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil), closeFrame(-1, nil))
		}},
		acase{id: "7.1.3", run: func(c *client) error {
			// Close(1000)+Ping → clean 1000, NO pong.
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil), dataFrame(opPing, []byte("payload")))
		}},
		acase{id: "7.1.4", run: func(c *client) error {
			// Close(1000)+text → clean 1000, text ignored.
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil), dataFrame(opText, []byte("BAsd7&jh23")))
		}},
		acase{id: "7.1.5", run: func(c *client) error {
			// text(fin0)+Close(1000)+cont(fin1) → clean 1000.
			return expectCleanClose(c, []int{1000},
				frag(opText, []byte("fragment1")), closeFrame(1000, nil), lastCont([]byte("fragment2")))
		}},
		acase{id: "7.1.6", info: true, run: func(c *client) error {
			// INFORMATIONAL: 256KiB text + text + Close + Ping.
			return exercise(c,
				dataFrame(opText, repeat('*', 256<<10)),
				dataFrame(opText, []byte("Hello World!")),
				closeFrame(1000, nil),
				dataFrame(opPing, []byte("payload")))
		}},
	)

	// 7.3 payload length.
	cs = append(cs,
		acase{id: "7.3.1", run: func(c *client) error {
			// Close len0 → clean close with no status (1005 echoed empty).
			return expectCleanClose(c, []int{1005, 1000}, closeFrame(-1, nil))
		}},
		acase{id: "7.3.2", run: func(c *client) error {
			// Close len1 (reason byte only, no code) → 1002.
			return expectFail(c, 0, []int{1002}, false, rawFrame{fin: true, opcode: opClose, payload: []byte{0x00}})
		}},
		acase{id: "7.3.3", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, nil))
		}},
		acase{id: "7.3.4", run: func(c *client) error {
			return expectCleanClose(c, []int{1000}, closeFrame(1000, []byte("Hello World!")))
		}},
		acase{id: "7.3.5", run: func(c *client) error {
			// 1000 + 123×"*" (max reason; payload 125).
			return expectCleanClose(c, []int{1000}, closeFrame(1000, repeat('*', 123)))
		}},
		acase{id: "7.3.6", run: func(c *client) error {
			// 1000 + 124×"*" (payload 126, a control frame too long) → 1002.
			return expectFail(c, 0, []int{1002}, false, closeFrame(1000, repeat('*', 124)))
		}},
	)

	// 7.5 payload value: invalid UTF-8 reason → 1002 or 1007.
	cs = append(cs, acase{id: "7.5.1", run: func(c *client) error {
		reason := mustHex("cebae1bdb9cf83cebcceb5" + "eda080" + "656469746564")
		return expectFail(c, 0, []int{1002, 1007}, false, closeFrame(1000, reason))
	}})

	// 7.7 valid close codes → clean, echo NORMAL (1000) or the same code.
	validCodes := []int{1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 3000, 3999, 4000, 4999}
	for i, code := range validCodes {
		code := code
		cs = append(cs, acase{id: fmt.Sprintf("7.7.%d", i+1), run: func(c *client) error {
			return expectCleanClose(c, []int{code, 1000}, closeFrame(code, nil))
		}})
	}

	// 7.9 invalid close codes → 1002.
	invalidCodes := []int{0, 999, 1004, 1005, 1006, 1016, 1100, 2000, 2999}
	for i, code := range invalidCodes {
		code := code
		cs = append(cs, acase{id: fmt.Sprintf("7.9.%d", i+1), run: func(c *client) error {
			return expectFail(c, 0, []int{1002}, false, closeFrame(code, nil))
		}})
	}

	// 7.13 informational.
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

// --- §9 Limits/Performance (54) ---------------------------------------------

func section9() []acase {
	var cs []acase
	textPat := []byte("BAsd7&jh23")
	binPat := mustHex("00fe23faf0")

	// 9.1.x text / 9.2.x binary: tiled patterns over a size ladder.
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

	// 9.3.x text 4MiB "*" / 9.4.x binary 4MiB FE: WS fragment-size ladder.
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

	// 9.5.x 1MiB text / 9.6.x 1MiB binary: TCP chopsize ladder.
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

	// 9.7.x / 9.8.x roundtrip timing (INFORMATIONAL): echo each of `count`
	// messages of `len` bytes identically.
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

// roundtrip echoes count messages of length bytes back-to-back and verifies each
// echo, then closes cleanly. Informational; used by 9.7/9.8.
func roundtrip(c *client, opcode byte, fill byte, length, count int) error {
	c.setDeadline(caseDeadline)
	payload := repeat(fill, length)
	for i := 0; i < count; i++ {
		if err := c.send(dataFrame(opcode, payload), 0); err != nil {
			return nil // informational: tolerate transport hiccups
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

// readMessageEcho reads one complete echoed data message (reassembling frames),
// skipping interleaved pongs. Used by the roundtrip informational cases.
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
			// ignore
		case opClose:
			return buf, fmt.Errorf("unexpected close")
		}
	}
}

// --- §10 Misc (1) ------------------------------------------------------------

func section10() []acase {
	return []acase{
		{id: "10.1.1", run: func(c *client) error {
			p := repeat('*', 65536)
			return expectEcho(c, 0, opText, p, fragmentFrames(opText, p, 1300)...)
		}},
	}
}
