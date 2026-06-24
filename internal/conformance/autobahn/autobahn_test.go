package autobahn

import (
	"fmt"
	"sort"
	"testing"
)

// TestAutobahn runs the Go-native Autobahn fuzzingclient reproduction against
// the in-process maws echo server: §1-10 (301 cases), §12 (90 compressed
// payloads) and §13 (126 permessage-deflate parameter negotiations). Every
// non-informational case must conform; informational cases always pass; the 36
// §13 reduced-server-window cases (13.3.*/13.5.*) are conformantly DECLINED
// (Autobahn's UNIMPLEMENTED equivalent) and counted in their own column — they
// must still pass (valid decline + working echo), they are simply not ordinary
// passes. A per-section summary table is printed at the end.
//
// Heavy cases (the 8/16 MiB §9.1/9.2 echoes and the §9.7/9.8 timing group) are
// skipped under `go test -short`; a full default run exercises every case.
func TestAutobahn(t *testing.T) {
	srv := newEchoServer()
	defer srv.Close()
	runAutobahnCatalog(t, srv.addr, "Go-native, blocking Conn")
}

// runAutobahnCatalog runs the full §1-13 catalog against the echo server at addr
// (host:port) and prints the per-section summary. It is shared by TestAutobahn
// (the blocking Conn read path) and TestAutobahnProto (the push parser), so both
// servers are held to the identical 466 pass + 36 conformant declines + 15
// informational, 0 fail result over the same 517 cases.
func runAutobahnCatalog(t *testing.T, addr, title string) {
	cases := allCases()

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
			c, err := dialExt(addr, cs.dialOffer)
			if err != nil {
				t.Fatalf("dial/handshake: %v", err)
			}
			defer c.Close()

			runErr := func() (e error) {
				defer func() {
					if r := recover(); r != nil {
						e = fmt.Errorf("panic: %v", r)
					}
				}()
				return cs.run(c)
			}()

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
	t.Logf("=== Autobahn conformance summary (%s, §1-13) ===", title)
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
	t.Logf("pass: %d; declined(conformant): %d; fail: %d; informational: %d; skipped(heavy): %d",
		gPass, gDecl, gFail, gInfo, gSkip)

	if gFail > 0 {
		t.Errorf("FAILED cases: %v", failures)
	}
}
