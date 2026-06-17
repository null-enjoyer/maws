package autobahn

import (
	"fmt"
	"sort"
	"testing"
)

// TestAutobahn runs the Go-native Autobahn fuzzingclient reproduction (sections
// 1-10, 301 cases) against the in-process maws echo server. Every
// non-informational case must conform; informational cases always pass. A
// per-section summary table is printed at the end.
//
// Heavy cases (the 8/16 MiB §9.1/9.2 echoes and the §9.7/9.8 timing group) are
// skipped under `go test -short`; a full default run exercises all 301.
func TestAutobahn(t *testing.T) {
	srv := newEchoServer()
	defer srv.Close()

	cases := allCases()

	type tally struct{ pass, fail, info, skip, total int }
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
			c, err := dial(srv.addr)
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
		case ok:
			tl.pass++
		default:
			tl.fail++
			failures = append(failures, cs.id)
		}
	}

	sort.Ints(order)

	var grandPass, grandFail, grandInfo, grandSkip, grandTotal int
	t.Log("")
	t.Log("=== Autobahn conformance summary (Go-native, §1-10) ===")
	t.Logf("%-8s %6s %6s %6s %6s %6s", "section", "pass", "fail", "info", "skip", "total")
	for _, sec := range order {
		tl := sections[sec]
		t.Logf("§%-7d %6d %6d %6d %6d %6d", sec, tl.pass, tl.fail, tl.info, tl.skip, tl.total)
		grandPass += tl.pass
		grandFail += tl.fail
		grandInfo += tl.info
		grandSkip += tl.skip
		grandTotal += tl.total
	}
	t.Logf("%-8s %6d %6d %6d %6d %6d", "TOTAL", grandPass, grandFail, grandInfo, grandSkip, grandTotal)
	t.Logf("non-informational pass/fail: %d/%d; informational: %d; skipped(heavy): %d",
		grandPass, grandFail, grandInfo, grandSkip)

	if grandFail > 0 {
		t.Errorf("FAILED cases: %v", failures)
	}
}
