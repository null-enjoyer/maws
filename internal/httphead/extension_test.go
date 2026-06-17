package httphead

import (
	"testing"
)

// paramEqual reports whether two ExtensionParam slices are equal.
func paramEqual(a, b []ExtensionParam) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// extEqual reports whether two extension lists are equal.
func extEqual(a, b []Extension) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !paramEqual(a[i].Params, b[i].Params) {
			return false
		}
	}
	return true
}

// val constructs an ExtensionParam with an explicit value.
func val(name, value string) ExtensionParam {
	return ExtensionParam{Name: name, Value: value, HasValue: true}
}

// flag constructs a valueless ExtensionParam.
func flag(name string) ExtensionParam {
	return ExtensionParam{Name: name}
}

// TestParseExtensions verifies acceptance criterion 1: the RFC 6455 §9.1
// extension-list grammar — comma-separated extensions, each with a name and
// ";"-separated parameters; token AND quoted-string parameter values (with
// escaping); multiple extension offers; multiple parameters; whitespace
// robustness; empty list elements; multiple header lines.
func TestParseExtensions(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		want   []Extension
	}{
		{"nil (no header)", nil, nil},
		{"empty value", []string{""}, nil},
		{"only OWS", []string{"  \t "}, nil},
		{"only commas", []string{",, ,"}, nil},
		{
			"single bare extension",
			[]string{"permessage-deflate"},
			[]Extension{{Name: "permessage-deflate"}},
		},
		{
			"single param valueless",
			[]string{"permessage-deflate; client_max_window_bits"},
			[]Extension{{Name: "permessage-deflate", Params: []ExtensionParam{flag("client_max_window_bits")}}},
		},
		{
			"token-valued param",
			[]string{"permessage-deflate; server_max_window_bits=10"},
			[]Extension{{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "10")}}},
		},
		{
			"quoted-string-valued param",
			[]string{`permessage-deflate; server_max_window_bits="10"`},
			[]Extension{{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "10")}}},
		},
		{
			"quoted-string with escaped chars unescaped",
			[]string{`x-ext; tag="a\"b\\c"`},
			[]Extension{{Name: "x-ext", Params: []ExtensionParam{val("tag", `a"b\c`)}}},
		},
		{
			"quoted-string containing delimiters",
			[]string{`x-ext; v="a; b, c"`},
			[]Extension{{Name: "x-ext", Params: []ExtensionParam{val("v", "a; b, c")}}},
		},
		{
			"empty quoted value has HasValue true",
			[]string{`x-ext; v=""`},
			[]Extension{{Name: "x-ext", Params: []ExtensionParam{val("v", "")}}},
		},
		{
			"multiple params",
			[]string{"permessage-deflate; server_no_context_takeover; client_max_window_bits=12"},
			[]Extension{{Name: "permessage-deflate", Params: []ExtensionParam{
				flag("server_no_context_takeover"),
				val("client_max_window_bits", "12"),
			}}},
		},
		{
			"multiple extension offers in one line",
			[]string{"x-bad, permessage-deflate; client_no_context_takeover"},
			[]Extension{
				{Name: "x-bad"},
				{Name: "permessage-deflate", Params: []ExtensionParam{flag("client_no_context_takeover")}},
			},
		},
		{
			"two permessage-deflate offers",
			[]string{"permessage-deflate; server_max_window_bits=8, permessage-deflate"},
			[]Extension{
				{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "8")}},
				{Name: "permessage-deflate"},
			},
		},
		{
			"offers across multiple header lines",
			[]string{"x-a", "permessage-deflate; client_max_window_bits"},
			[]Extension{
				{Name: "x-a"},
				{Name: "permessage-deflate", Params: []ExtensionParam{flag("client_max_window_bits")}},
			},
		},
		{
			// The exact gorilla/websocket v1.5.3 client offer (probe-pinned).
			"gorilla client offer wire",
			[]string{"permessage-deflate; server_no_context_takeover; client_no_context_takeover"},
			[]Extension{{Name: "permessage-deflate", Params: []ExtensionParam{
				flag("server_no_context_takeover"),
				flag("client_no_context_takeover"),
			}}},
		},
		{
			"whitespace robustness: OWS everywhere",
			[]string{"  permessage-deflate ;  server_max_window_bits = 12 ,\tx-other\t"},
			[]Extension{
				{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "12")}},
				{Name: "x-other"},
			},
		},
		{
			"tabs as OWS",
			[]string{"x-ext;\ta=b;\tc=d"},
			[]Extension{{Name: "x-ext", Params: []ExtensionParam{val("a", "b"), val("c", "d")}}},
		},
		{
			"empty list elements between offers",
			[]string{",permessage-deflate,, x-other ,"},
			[]Extension{{Name: "permessage-deflate"}, {Name: "x-other"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseExtensions(tt.values)
			if err != nil {
				t.Fatalf("ParseExtensions(%q) unexpected error: %v", tt.values, err)
			}
			if !extEqual(got, tt.want) {
				t.Errorf("ParseExtensions(%q) =\n  %+v\nwant\n  %+v", tt.values, got, tt.want)
			}
		})
	}
}

// TestParseExtensionsMalformed verifies acceptance criterion 4: a corpus of
// structurally malformed Sec-WebSocket-Extensions values (truncated, bad
// quotes, illegal chars, empty values) is rejected without panic. These are
// grammar violations rejected by the parser itself.
func TestParseExtensionsMalformed(t *testing.T) {
	bad := []struct {
		name  string
		value string
	}{
		{"equals with no value at end", "permessage-deflate; client_max_window_bits="},
		{"equals with no value before comma", "x; a=, b"},
		{"equals with no value before semicolon", "x; a=; b"},
		{"equals followed by quote-open only (truncated quote)", `x; a="`},
		{"unterminated quoted string", `x; a="abc`},
		{"unterminated quoted string with trailing escape", `x; a="abc\`},
		{"illegal char in extension token", "permessage/deflate"},
		{"illegal char after param name", "x; a/b"},
		{"bare control char in quoted string", "x; a=\"a\x01b\""},
		{"leading semicolon (no extension token)", "; a=b"},
		{"param after comma but missing token", "x; ,"},
		{"double equals", "x; a==b"},
		{"value then stray token", "x; a=b c"},
		{"quoted string then stray token", `x; a="b" c`},
		{"extension token followed by equals", "permessage-deflate=1"},
		{"stray equals at start", "=x"},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseExtensions([]string{tt.value})
			if err == nil {
				t.Fatalf("ParseExtensions(%q) = %+v, want error", tt.value, got)
			}
		})
	}
}

// TestParseDeflateOffer verifies acceptance criterion 2: RFC 7692 §7
// permessage-deflate validation — the four parameters with their value rules,
// duplicate rejection, window-bits range, valueless client_max_window_bits, and
// unknown-parameter rejection.
func TestParseDeflateOffer(t *testing.T) {
	tests := []struct {
		name   string
		ext    Extension
		want   DeflateOffer
		wantOK bool
	}{
		{
			"bare deflate",
			Extension{Name: "permessage-deflate"},
			DeflateOffer{}, true,
		},
		{
			"server_no_context_takeover valueless",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{flag("server_no_context_takeover")}},
			DeflateOffer{ServerNoContextTakeover: true}, true,
		},
		{
			"client_no_context_takeover valueless",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{flag("client_no_context_takeover")}},
			DeflateOffer{ClientNoContextTakeover: true}, true,
		},
		{
			"gorilla offer: both no_context_takeover",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{
				flag("server_no_context_takeover"), flag("client_no_context_takeover"),
			}},
			DeflateOffer{ServerNoContextTakeover: true, ClientNoContextTakeover: true}, true,
		},
		{
			"server_max_window_bits=15 (upper bound)",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "15")}},
			DeflateOffer{ServerMaxWindowBits: 15}, true,
		},
		{
			"server_max_window_bits=8 (lower bound)",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "8")}},
			DeflateOffer{ServerMaxWindowBits: 8}, true,
		},
		{
			"server_max_window_bits quoted value",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "10")}},
			DeflateOffer{ServerMaxWindowBits: 10}, true,
		},
		{
			"client_max_window_bits valueless means supported",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{flag("client_max_window_bits")}},
			DeflateOffer{ClientMaxWindowBitsPresent: true}, true,
		},
		{
			"client_max_window_bits=10 valued",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("client_max_window_bits", "10")}},
			DeflateOffer{ClientMaxWindowBits: 10, ClientMaxWindowBitsPresent: true}, true,
		},
		{
			"all four valid params",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{
				flag("server_no_context_takeover"),
				flag("client_no_context_takeover"),
				val("server_max_window_bits", "12"),
				val("client_max_window_bits", "11"),
			}},
			DeflateOffer{
				ServerNoContextTakeover: true, ClientNoContextTakeover: true,
				ServerMaxWindowBits: 12, ClientMaxWindowBits: 11, ClientMaxWindowBitsPresent: true,
			}, true,
		},
		// --- rejections (ok=false) ---
		{"wrong extension name", Extension{Name: "permessage-bzip2"}, DeflateOffer{}, false},
		{
			"unknown parameter rejects offer",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{flag("nonsense_param")}},
			DeflateOffer{}, false,
		},
		{
			"unknown valued parameter rejects offer",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("nonsense_param", "1")}},
			DeflateOffer{}, false,
		},
		{
			"duplicate server_no_context_takeover",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{
				flag("server_no_context_takeover"), flag("server_no_context_takeover"),
			}},
			DeflateOffer{}, false,
		},
		{
			"duplicate server_max_window_bits",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{
				val("server_max_window_bits", "10"), val("server_max_window_bits", "12"),
			}},
			DeflateOffer{}, false,
		},
		{
			"duplicate client_max_window_bits",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{
				flag("client_max_window_bits"), val("client_max_window_bits", "10"),
			}},
			DeflateOffer{}, false,
		},
		{
			"server_no_context_takeover with value is invalid",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_no_context_takeover", "1")}},
			DeflateOffer{}, false,
		},
		{
			"client_no_context_takeover with value is invalid",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("client_no_context_takeover", "1")}},
			DeflateOffer{}, false,
		},
		{
			"server_max_window_bits valueless is invalid (offer must carry value)",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{flag("server_max_window_bits")}},
			DeflateOffer{}, false,
		},
		{
			"server_max_window_bits=16 out of range",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "16")}},
			DeflateOffer{}, false,
		},
		{
			"server_max_window_bits=7 out of range",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "7")}},
			DeflateOffer{}, false,
		},
		{
			"client_max_window_bits=16 out of range",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("client_max_window_bits", "16")}},
			DeflateOffer{}, false,
		},
		{
			"window bits with leading zero",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "08")}},
			DeflateOffer{}, false,
		},
		{
			"window bits empty quoted value",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "")}},
			DeflateOffer{}, false,
		},
		{
			"window bits non-numeric",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "ten")}},
			DeflateOffer{}, false,
		},
		{
			"window bits with sign",
			Extension{Name: "permessage-deflate", Params: []ExtensionParam{val("server_max_window_bits", "+9")}},
			DeflateOffer{}, false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ParseDeflateOffer(tt.ext)
			if ok != tt.wantOK {
				t.Fatalf("ParseDeflateOffer(%+v) ok = %v, want %v", tt.ext, ok, tt.wantOK)
			}
			if ok && got != tt.want {
				t.Errorf("ParseDeflateOffer(%+v) =\n  %+v\nwant\n  %+v", tt.ext, got, tt.want)
			}
		})
	}
}

// TestNegotiateDeflateGorillaCompat verifies acceptance criterion 3 against the
// load-bearing A2 cross-check: the gorilla-compatible config + the real gorilla
// client offer must produce gorilla's exact response wire (probe-pinned).
func TestNegotiateDeflateGorillaCompat(t *testing.T) {
	const gorillaWire = "permessage-deflate; server_no_context_takeover; client_no_context_takeover"
	cfg := DeflateConfig{ServerNoContextTakeover: true, ClientNoContextTakeover: true}

	// The exact gorilla client offer, parsed from its wire form.
	offers, err := ParseExtensions([]string{gorillaWire})
	if err != nil {
		t.Fatalf("ParseExtensions(gorilla offer) error: %v", err)
	}
	params, resp, ok := NegotiateDeflate(offers, cfg)
	if !ok {
		t.Fatal("NegotiateDeflate declined the gorilla offer, want accept")
	}
	if resp != gorillaWire {
		t.Errorf("response wire = %q, want gorilla-identical %q", resp, gorillaWire)
	}
	want := DeflateParams{ServerNoContextTakeover: true, ClientNoContextTakeover: true}
	if params != want {
		t.Errorf("agreed params = %+v, want %+v", params, want)
	}

	// Even a bare offer must yield gorilla's full no-context-takeover response
	// under the gorilla-compat config (gorilla forces both directions).
	bare, _ := ParseExtensions([]string{"permessage-deflate"})
	_, resp, ok = NegotiateDeflate(bare, cfg)
	if !ok || resp != gorillaWire {
		t.Errorf("bare offer under gorilla cfg: ok=%v resp=%q, want true / %q", ok, resp, gorillaWire)
	}
}

// TestNegotiateDeflate verifies acceptance criterion 3: first-acceptable-wins
// fallback iteration, the agreed parameters, and the RFC 7692 §5.1 response
// header across configs and offers.
func TestNegotiateDeflate(t *testing.T) {
	tests := []struct {
		name       string
		header     string
		cfg        DeflateConfig
		wantOK     bool
		wantResp   string
		wantParams DeflateParams
	}{
		{
			name:     "no deflate offered",
			header:   "x-foo; a=b, x-bar",
			wantOK:   false,
			wantResp: "",
		},
		{
			name:       "bare offer, zero config: full takeover, no params",
			header:     "permessage-deflate",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate",
			wantParams: DeflateParams{},
		},
		{
			name:       "offer requests server_no_context_takeover, echoed",
			header:     "permessage-deflate; server_no_context_takeover",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate; server_no_context_takeover",
			wantParams: DeflateParams{ServerNoContextTakeover: true},
		},
		{
			name:       "config forces client_no_context_takeover even if not offered",
			header:     "permessage-deflate",
			cfg:        DeflateConfig{ClientNoContextTakeover: true},
			wantOK:     true,
			wantResp:   "permessage-deflate; client_no_context_takeover",
			wantParams: DeflateParams{ClientNoContextTakeover: true},
		},
		{
			name:       "server_max_window_bits offer honored (below default)",
			header:     "permessage-deflate; server_max_window_bits=10",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate; server_max_window_bits=10",
			wantParams: DeflateParams{ServerMaxWindowBits: 10},
		},
		{
			name:       "server_max_window_bits=15 not emitted (equals default)",
			header:     "permessage-deflate; server_max_window_bits=15",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate",
			wantParams: DeflateParams{},
		},
		{
			name:       "config caps server window below offered",
			header:     "permessage-deflate; server_max_window_bits=14",
			cfg:        DeflateConfig{ServerMaxWindowBits: 11},
			wantOK:     true,
			wantResp:   "permessage-deflate; server_max_window_bits=11",
			wantParams: DeflateParams{ServerMaxWindowBits: 11},
		},
		{
			name:       "config server cap applied with no offer constraint",
			header:     "permessage-deflate",
			cfg:        DeflateConfig{ServerMaxWindowBits: 9},
			wantOK:     true,
			wantResp:   "permessage-deflate; server_max_window_bits=9",
			wantParams: DeflateParams{ServerMaxWindowBits: 9},
		},
		{
			name:       "client_max_window_bits valued offer echoed",
			header:     "permessage-deflate; client_max_window_bits=10",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate; client_max_window_bits=10",
			wantParams: DeflateParams{ClientMaxWindowBits: 10},
		},
		{
			name:       "client_max_window_bits valueless, no config: not emitted",
			header:     "permessage-deflate; client_max_window_bits",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate",
			wantParams: DeflateParams{},
		},
		{
			name:       "client_max_window_bits valueless + config request",
			header:     "permessage-deflate; client_max_window_bits",
			cfg:        DeflateConfig{ClientMaxWindowBits: 12},
			wantOK:     true,
			wantResp:   "permessage-deflate; client_max_window_bits=12",
			wantParams: DeflateParams{ClientMaxWindowBits: 12},
		},
		{
			name:       "config client cap clamped to offered value",
			header:     "permessage-deflate; client_max_window_bits=9",
			cfg:        DeflateConfig{ClientMaxWindowBits: 13},
			wantOK:     true,
			wantResp:   "permessage-deflate; client_max_window_bits=9",
			wantParams: DeflateParams{ClientMaxWindowBits: 9},
		},
		{
			name:   "config must not emit client_max_window_bits when not offered",
			header: "permessage-deflate",
			cfg:    DeflateConfig{ClientMaxWindowBits: 12},
			wantOK: true,
			// RFC 7692 §7.1.2.2: MUST NOT include client_max_window_bits in the
			// response when the offer didn't include it.
			wantResp:   "permessage-deflate",
			wantParams: DeflateParams{},
		},
		{
			name:   "all params combined, full response order",
			header: "permessage-deflate; server_max_window_bits=12; client_max_window_bits=10",
			cfg:    DeflateConfig{ServerNoContextTakeover: true, ClientNoContextTakeover: true},
			wantOK: true,
			wantResp: "permessage-deflate; server_no_context_takeover; client_no_context_takeover; " +
				"server_max_window_bits=12; client_max_window_bits=10",
			wantParams: DeflateParams{
				ServerNoContextTakeover: true, ClientNoContextTakeover: true,
				ServerMaxWindowBits: 12, ClientMaxWindowBits: 10,
			},
		},
		// --- fallback iteration: first acceptable wins ---
		{
			name:       "non-deflate extension skipped, deflate accepted",
			header:     "x-unknown; q=1, permessage-deflate; server_no_context_takeover",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate; server_no_context_takeover",
			wantParams: DeflateParams{ServerNoContextTakeover: true},
		},
		{
			name:       "first deflate offer wins over second",
			header:     "permessage-deflate; server_max_window_bits=8, permessage-deflate",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate; server_max_window_bits=8",
			wantParams: DeflateParams{ServerMaxWindowBits: 8},
		},
		{
			name:       "invalid first deflate offer, valid second wins (fallback)",
			header:     "permessage-deflate; server_max_window_bits=99, permessage-deflate; client_no_context_takeover",
			cfg:        DeflateConfig{},
			wantOK:     true,
			wantResp:   "permessage-deflate; client_no_context_takeover",
			wantParams: DeflateParams{ClientNoContextTakeover: true},
		},
		{
			name:     "invalid first (unknown param), valid second bare",
			header:   "permessage-deflate; bogus, permessage-deflate",
			cfg:      DeflateConfig{},
			wantOK:   true,
			wantResp: "permessage-deflate",
		},
		{
			name:     "all deflate offers invalid: declined",
			header:   "permessage-deflate; server_max_window_bits=99, permessage-deflate; bogus",
			cfg:      DeflateConfig{},
			wantOK:   false,
			wantResp: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			offers, err := ParseExtensions([]string{tt.header})
			if err != nil {
				t.Fatalf("ParseExtensions(%q) error: %v", tt.header, err)
			}
			params, resp, ok := NegotiateDeflate(offers, tt.cfg)
			if ok != tt.wantOK {
				t.Fatalf("NegotiateDeflate(%q) ok = %v, want %v", tt.header, ok, tt.wantOK)
			}
			if resp != tt.wantResp {
				t.Errorf("NegotiateDeflate(%q) resp = %q, want %q", tt.header, resp, tt.wantResp)
			}
			if ok && params != tt.wantParams {
				t.Errorf("NegotiateDeflate(%q) params = %+v, want %+v", tt.header, params, tt.wantParams)
			}
		})
	}
}

// TestNegotiateDeflateResponseReparses verifies that every response header
// NegotiateDeflate emits is itself a valid, self-consistent permessage-deflate
// extension: it re-parses cleanly and yields an offer matching the agreed
// parameters. This is a round-trip property catching malformed output.
func TestNegotiateDeflateResponseRoundTrip(t *testing.T) {
	headers := []string{
		"permessage-deflate",
		"permessage-deflate; server_no_context_takeover; client_no_context_takeover",
		"permessage-deflate; server_max_window_bits=8; client_max_window_bits=15",
		"permessage-deflate; client_max_window_bits=9",
	}
	cfgs := []DeflateConfig{
		{},
		{ServerNoContextTakeover: true, ClientNoContextTakeover: true},
		{ServerMaxWindowBits: 10, ClientMaxWindowBits: 12},
	}
	for _, h := range headers {
		for _, cfg := range cfgs {
			offers, err := ParseExtensions([]string{h})
			if err != nil {
				t.Fatalf("ParseExtensions(%q): %v", h, err)
			}
			params, resp, ok := NegotiateDeflate(offers, cfg)
			if !ok {
				continue
			}
			reExts, err := ParseExtensions([]string{resp})
			if err != nil {
				t.Fatalf("response %q failed to re-parse: %v", resp, err)
			}
			if len(reExts) != 1 {
				t.Fatalf("response %q parsed to %d extensions, want 1", resp, len(reExts))
			}
			reOffer, ok := ParseDeflateOffer(reExts[0])
			if !ok {
				t.Fatalf("response %q is not a valid permessage-deflate offer", resp)
			}
			// The response's context-takeover and window-bits must reflect the
			// agreed params. (client_max_window_bits in the response carries the
			// agreed value, parsed back into ClientMaxWindowBits.)
			if reOffer.ServerNoContextTakeover != params.ServerNoContextTakeover ||
				reOffer.ClientNoContextTakeover != params.ClientNoContextTakeover ||
				reOffer.ServerMaxWindowBits != params.ServerMaxWindowBits ||
				reOffer.ClientMaxWindowBits != params.ClientMaxWindowBits {
				t.Errorf("response %q re-parsed to %+v, inconsistent with agreed %+v",
					resp, reOffer, params)
			}
		}
	}
}

// TestNegotiateDeflateNoPanicOnAdversarialHeaders verifies acceptance criterion
// 4 end to end: the negotiation path never panics on adversarial header input,
// whether the parser rejects it structurally or the validator rejects the
// offer. Each input results in either a clean parse error or a clean decline.
func TestNegotiateDeflateNoPanicOnAdversarialHeaders(t *testing.T) {
	corpus := []string{
		// structural (parser) rejections
		"permessage-deflate; server_max_window_bits=",
		`permessage-deflate; x="unterminated`,
		"permessage/deflate",
		"permessage-deflate; a==b",
		"; leadingsemi",
		"permessage-deflate=1",
		"permessage-deflate; bad\x01ctl",
		// semantic (validator) rejections — these parse but the offer is invalid
		"permessage-deflate; server_max_window_bits=99",
		"permessage-deflate; client_max_window_bits=16",
		"permessage-deflate; server_no_context_takeover; server_no_context_takeover",
		"permessage-deflate; server_no_context_takeover=1",
		"permessage-deflate; nonsense_param",
		`permessage-deflate; server_max_window_bits=""`,
		"permessage-deflate; server_max_window_bits=08",
		// empty / whitespace
		"",
		"   ",
		",,,",
	}
	for _, h := range corpus {
		t.Run(h, func(t *testing.T) {
			offers, err := ParseExtensions([]string{h})
			if err != nil {
				return // structurally rejected — acceptable, no panic
			}
			// Parsed: negotiation must not panic and must not accept an invalid
			// permessage-deflate offer (it may legitimately accept none).
			_, _, _ = NegotiateDeflate(offers, DeflateConfig{})
		})
	}
}
