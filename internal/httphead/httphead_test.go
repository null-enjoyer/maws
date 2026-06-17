package httphead

import (
	"encoding/base64"
	"testing"
)

// TestComputeAcceptKey verifies acceptance criterion 1:
// ComputeAcceptKey(key) = base64(SHA-1(key + GUID)), including the
// RFC 6455 §4.2.2 worked example.
func TestComputeAcceptKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
		want string
	}{
		{
			// The worked example from RFC 6455 §1.3 / §4.2.2.
			name: "rfc6455 worked example",
			key:  "dGhlIHNhbXBsZSBub25jZQ==",
			want: "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
		},
		{
			// Independently computed outside Go:
			// printf '%s' 'AQIDBAUGBwgJCgsMDQ4PEA==258EAFA5-E914-47DA-95CA-C5AB0DC85B11' \
			//   | sha1sum | xxd -r -p | base64
			name: "second independent vector",
			key:  "AQIDBAUGBwgJCgsMDQ4PEA==",
			want: "C/0nmHhBztSRGR1CwL6Tf4ZjwpY=",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ComputeAcceptKey(tt.key); got != tt.want {
				t.Errorf("ComputeAcceptKey(%q) = %q, want %q", tt.key, got, tt.want)
			}
		})
	}
}

// TestGenerateKey verifies acceptance criterion 2: a generated key is
// standard base64 decoding to exactly 16 bytes and passes IsValidKey.
func TestGenerateKey(t *testing.T) {
	k1, err := GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey() error = %v", err)
	}
	p, err := base64.StdEncoding.DecodeString(k1)
	if err != nil {
		t.Fatalf("GenerateKey() = %q, not valid standard base64: %v", k1, err)
	}
	if len(p) != 16 {
		t.Errorf("GenerateKey() decodes to %d bytes, want 16", len(p))
	}
	if !IsValidKey(k1) {
		t.Errorf("IsValidKey(GenerateKey()) = false, want true (key %q)", k1)
	}

	k2, err := GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey() error = %v", err)
	}
	if k1 == k2 {
		t.Errorf("two GenerateKey() calls returned the same key %q; want random keys", k1)
	}
}

// TestIsValidKey verifies the key-format validation helper from acceptance
// criterion 2: accepts exactly the standard base64 encodings of 16 bytes.
func TestIsValidKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
		want bool
	}{
		{"rfc sample key", "dGhlIHNhbXBsZSBub25jZQ==", true},
		{"all zero bytes", "AAAAAAAAAAAAAAAAAAAAAA==", true},
		{"empty", "", false},
		{"short garbage", "abc", false},
		{"15 bytes", base64.StdEncoding.EncodeToString(make([]byte, 15)), false},
		{"17 bytes", base64.StdEncoding.EncodeToString(make([]byte, 17)), false},
		{"unpadded 16-byte encoding", "dGhlIHNhbXBsZSBub25jZQ", false},
		{"24 chars invalid base64", "!!!!!!!!!!!!!!!!!!!!!!!!", false},
		{"embedded newline", "dGhlIHNhbXBsZSBub25jZQ\n==", false},
		{"embedded space", "dGhlIHNhbXBsZSBub2 jZQ==", false},
		{"over-long padding", "dGhlIHNhbXBsZSBub25jZ===", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsValidKey(tt.key); got != tt.want {
				t.Errorf("IsValidKey(%q) = %v, want %v", tt.key, got, tt.want)
			}
		})
	}
}

// TestTokenListContains verifies acceptance criterion 3: case-insensitive
// token membership across multiple header values and comma-separated lists
// with OWS handling, including empty/missing headers.
func TestTokenListContains(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		token  string
		want   bool
	}{
		{"missing header (nil)", nil, "upgrade", false},
		{"empty slice", []string{}, "upgrade", false},
		{"single empty value", []string{""}, "upgrade", false},
		{"exact match", []string{"Upgrade"}, "Upgrade", true},
		{"case-insensitive match", []string{"UPGRADE"}, "upgrade", true},
		{"mixed case", []string{"uPgRaDe"}, "Upgrade", true},
		{"canonical keep-alive list", []string{"keep-alive, Upgrade"}, "upgrade", true},
		{"comma no space", []string{"keep-alive,Upgrade"}, "upgrade", true},
		{"tabs and spaces as OWS", []string{"keep-alive \t,\t Upgrade\t"}, "upgrade", true},
		{"leading and trailing OWS", []string{"  upgrade  "}, "upgrade", true},
		{"token across multiple header values", []string{"keep-alive", "Upgrade"}, "upgrade", true},
		{"second header value only", []string{"close", "keep-alive, upgrade"}, "upgrade", true},
		{"empty list elements", []string{",, upgrade ,,"}, "upgrade", true},
		{"not present", []string{"keep-alive"}, "upgrade", false},
		{"prefix is not a match", []string{"upgrades"}, "upgrade", false},
		{"token is prefix of element", []string{"upgrade"}, "upgrades", false},
		{"space-separated is one element, not a list", []string{"keep-alive Upgrade"}, "upgrade", false},
		{"split token does not match", []string{"up, grade"}, "upgrade", false},
		{"non-ASCII fold must not match (U+212A vs k)", []string{"K"}, "k", false},
		{"empty token never matches", []string{"keep-alive, upgrade"}, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := TokenListContains(tt.values, tt.token); got != tt.want {
				t.Errorf("TokenListContains(%q, %q) = %v, want %v", tt.values, tt.token, got, tt.want)
			}
		})
	}
}

// TestParseTokenList verifies the header-splitting half of acceptance
// criterion 5: multiple Sec-WebSocket-Protocol headers, comma lists, OWS,
// empty/missing headers, and case preservation.
func TestParseTokenList(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		want   []string
	}{
		{"missing header (nil)", nil, nil},
		{"single empty value", []string{""}, nil},
		{"single token", []string{"chat"}, []string{"chat"}},
		{"comma-separated list", []string{"chat, superchat"}, []string{"chat", "superchat"}},
		{
			"multiple header lines",
			[]string{"chat, superchat", "v2.chat"},
			[]string{"chat", "superchat", "v2.chat"},
		},
		{"OWS variants", []string{"  chat\t,\tsuperchat  "}, []string{"chat", "superchat"}},
		{"empty elements dropped", []string{"chat,,superchat,"}, []string{"chat", "superchat"}},
		{"case preserved", []string{"Chat, SUPERCHAT"}, []string{"Chat", "SUPERCHAT"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseTokenList(tt.values)
			if len(got) != len(tt.want) {
				t.Fatalf("ParseTokenList(%q) = %q, want %q", tt.values, got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("ParseTokenList(%q) = %q, want %q", tt.values, got, tt.want)
				}
			}
		})
	}
}

// TestSelectSubprotocol verifies acceptance criterion 4: first match in the
// SERVER's preference order, "" when no intersection — per gorilla godoc
// Upgrader.Subprotocols.
func TestSelectSubprotocol(t *testing.T) {
	tests := []struct {
		name          string
		serverPref    []string
		clientOffered []string
		want          string
	}{
		{
			// The load-bearing semantics: server order wins over client order.
			name:          "server preference order wins",
			serverPref:    []string{"a", "b"},
			clientOffered: []string{"b", "a"},
			want:          "a",
		},
		{
			name:          "first server entry not offered, second is",
			serverPref:    []string{"v3.chat", "v2.chat"},
			clientOffered: []string{"chat", "v2.chat"},
			want:          "v2.chat",
		},
		{"single common protocol", []string{"chat"}, []string{"chat"}, "chat"},
		{"no intersection", []string{"chat"}, []string{"soap"}, ""},
		{"nil server list", nil, []string{"chat"}, ""},
		{"empty server list", []string{}, []string{"chat"}, ""},
		{"nil client list", []string{"chat"}, nil, ""},
		{"both empty", nil, nil, ""},
		{
			// Subprotocol names are case-sensitive (RFC 6455 §4.1).
			name:          "case-sensitive comparison",
			serverPref:    []string{"Chat"},
			clientOffered: []string{"chat"},
			want:          "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := SelectSubprotocol(tt.serverPref, tt.clientOffered); got != tt.want {
				t.Errorf("SelectSubprotocol(%q, %q) = %q, want %q",
					tt.serverPref, tt.clientOffered, got, tt.want)
			}
		})
	}
}

// TestSelectSubprotocolFromMultipleHeaders verifies acceptance criterion 5
// end to end: multiple Sec-WebSocket-Protocol header lines parsed with
// ParseTokenList and negotiated with SelectSubprotocol.
func TestSelectSubprotocolFromMultipleHeaders(t *testing.T) {
	headerValues := []string{"chat, superchat", "v2.chat"}
	clientOffered := ParseTokenList(headerValues)

	if got := SelectSubprotocol([]string{"v2.chat", "chat"}, clientOffered); got != "v2.chat" {
		t.Errorf("SelectSubprotocol over parsed headers = %q, want %q", got, "v2.chat")
	}
	if got := SelectSubprotocol([]string{"superchat"}, clientOffered); got != "superchat" {
		t.Errorf("token from first header line: got %q, want %q", got, "superchat")
	}
	if got := SelectSubprotocol([]string{"none-offered"}, clientOffered); got != "" {
		t.Errorf("no intersection over parsed headers: got %q, want \"\"", got)
	}
}

// TestASCIIEqualFold pins the ASCII-only case-folding helper that backs
// TokenListContains, matching gorilla/websocket v1.5.3's white-box util_test.go
// TestEqualASCIIFold (triaged bucket (c) in compat_test/EXCLUSIONS.md S2.11:
// gorilla's equalASCIIFold is unexported; maws's equivalent is this
// internal asciiEqualFold). The load-bearing case is the non-ASCII pair: ASCII
// folding MUST NOT fold "Öyster"/"öyster" (RFC 7230 tokens are ASCII; U+00D6 and
// U+00F6 differ as bytes), unlike strings.EqualFold which would return true.
func TestASCIIEqualFold(t *testing.T) {
	tests := []struct {
		t, s string
		eq   bool
	}{
		{"WebSocket", "websocket", true},
		{"websocket", "WebSocket", true},
		{"Öyster", "öyster", false}, // non-ASCII must not fold
		{"WebSocket", "WetSocket", false},
	}
	for _, tt := range tests {
		if got := asciiEqualFold(tt.s, tt.t); got != tt.eq {
			t.Errorf("asciiEqualFold(%q, %q) = %v, want %v", tt.s, tt.t, got, tt.eq)
		}
	}
}
