package maws

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestUpgradeVersionExact requires Sec-WebSocket-Version to be exactly "13",
// per RFC 6455 4.2.1, rejecting a comma list or multiple header lines
func TestUpgradeVersionExact(t *testing.T) {
	cases := []struct {
		name   string
		set    func(*http.Request)
		reject bool
	}{
		{"exact-13", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "13") }, false},
		{"comma-list", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "13, 8") }, true},
		{"list-13-first", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "13,8") }, true},
		{"wrong", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "8") }, true},
		{"two-lines", func(r *http.Request) {
			r.Header.Set("Sec-WebSocket-Version", "13")
			r.Header.Add("Sec-WebSocket-Version", "8")
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newUpgradeRequest(t)
			tc.set(r)
			rec := httptest.NewRecorder()
			u := &Upgrader{}
			_, err := u.Upgrade(rec, r)
			// A valid request fails later at the hijack step (recorder has no
			// Hijacker) with a 500, never a 400; a rejected version is a 400
			if tc.reject {
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("status = %d, want 400 (rejected version)", rec.Code)
				}
				if got := rec.Header().Get("Sec-WebSocket-Version"); got != "13" {
					t.Fatalf("advertised version = %q, want 13", got)
				}
			} else {
				if rec.Code == http.StatusBadRequest {
					t.Fatalf("exact version 13 was rejected with 400")
				}
				if err == nil {
					t.Fatal("expected hijack failure on the recorder")
				}
			}
		})
	}
}

func TestOriginAllowedMalformedPattern(t *testing.T) {
	newReq := func(origin string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = "server.example"
		r.Header.Set("Origin", "http://"+origin)
		return r
	}

	// A malformed pattern surfaces as an error when nothing else matched,
	// instead of silently denying the origin
	u := &Upgrader{OriginPatterns: []string{"[bad"}}
	allowed, err := u.originAllowed(newReq("client.example"))
	if allowed {
		t.Fatal("allowed = true, want false for an unmatched origin")
	}
	if err == nil {
		t.Fatal("err = nil, want the malformed pattern surfaced")
	}

	// A malformed pattern must not stop a valid later pattern from matching
	u2 := &Upgrader{OriginPatterns: []string{"[bad", "*.good.example"}}
	allowed, err = u2.originAllowed(newReq("app.good.example"))
	if err != nil {
		t.Fatalf("err = %v, want valid pattern to match despite the bad one", err)
	}
	if !allowed {
		t.Fatal("allowed = false, want true for app.good.example matching *.good.example")
	}

	// Well-formed patterns that simply do not match still deny without an error
	u3 := &Upgrader{OriginPatterns: []string{"*.good.example"}}
	allowed, err = u3.originAllowed(newReq("evil.example"))
	if allowed || err != nil {
		t.Fatalf("allowed=%v err=%v, want false/nil for a clean non-match", allowed, err)
	}
}
