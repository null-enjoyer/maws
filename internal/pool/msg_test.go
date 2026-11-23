package pool

import "testing"

func TestMsgClassAndRouting(t *testing.T) {
	for _, tc := range []struct{ n, class int }{
		{1, MinSize}, {MinSize, MinSize}, {MinSize + 1, 2 * MinSize}, {33000, 64 << 10},
		{64 << 10, 64 << 10}, {64<<10 + 1, MinMid}, {MinMid, MinMid}, {MinMid + 1, 2 * MinMid}, {MaxMid, MaxMid},
	} {
		if got := MsgClass(tc.n); got != tc.class {
			t.Errorf("MsgClass(%d) = %d, want %d", tc.n, got, tc.class)
		}
		p := GetMsg(tc.n)
		if len(*p) != tc.n || cap(*p) != tc.class {
			t.Errorf("GetMsg(%d): len=%d cap=%d, want cap %d", tc.n, len(*p), cap(*p), tc.class)
		}
		PutMsg(p)
	}
	PutMsg(nil)
}

func TestMsgFits(t *testing.T) {
	for _, tc := range []struct {
		n, limit int
		ok       bool
	}{
		{33000, 40000, true}, // base tier exempt, at most 64 KiB
		{64 << 10, 1, true},
		{64<<10 + 1, 0, true},
		{64<<10 + 1, 100 << 10, false},
		{64<<10 + 1, MinMid, true},
		{200 << 10, 256 << 10, true},
		{200 << 10, 255 << 10, false},
	} {
		if got := MsgFits(tc.n, tc.limit); got != tc.ok {
			t.Errorf("MsgFits(%d, %d) = %t, want %t", tc.n, tc.limit, got, tc.ok)
		}
	}
}

func TestDecayHint(t *testing.T) {
	if got := DecayHint(100, 800); got != 800 {
		t.Fatalf("growth: %d", got)
	}
	h := 64 << 10
	for range 8 {
		h = DecayHint(h, 1024)
	}
	if h <= 1024 || h >= 64<<10 {
		t.Fatalf("decay after 8 small messages: %d", h)
	}
	for range 200 {
		h = DecayHint(h, 1024)
	}
	if h > 1024+8 {
		t.Fatalf("hint did not converge: %d", h)
	}
}
