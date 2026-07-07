package autobahn

import (
	"fmt"
	"sort"
	"testing"
)

func TestAutobahn(t *testing.T) {
	srv := newEchoServer()
	defer srv.Close()
	runAutobahnCatalog(t, srv.addr, "Go-native, blocking Conn")
}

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

	// Pin the headline conformance decomposition documented in README.md and
	// CASES.md (466 OK + 36 conformant declines + 15 informational, 517 total)
	// so a case reclassification can't silently drift the published numbers
	// while CI stays green. Heavy cases are skipped under -short, which changes
	// the tallies, so only assert the exact breakdown on a full run.
	if !testing.Short() {
		if gPass != 466 || gDecl != 36 || gInfo != 15 || gTotal != 517 {
			t.Errorf("conformance decomposition drifted: got pass=%d decl=%d info=%d total=%d, want 466/36/15/517",
				gPass, gDecl, gInfo, gTotal)
		}
	}
}
