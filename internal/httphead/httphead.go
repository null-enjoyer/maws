// Package httphead implements WebSocket handshake header utilities shared
// by the server (Upgrader) and client (Dialer) handshake code:
// Sec-WebSocket-Accept computation, Sec-WebSocket-Key generation and
// validation, RFC 7230 token-list membership for Connection/Upgrade, and
// subprotocol negotiation.
//
// This package runs only during the handshake; it is not hot-path code.
package httphead

import (
	"crypto/rand"
	"crypto/sha1" // #nosec: SHA-1 is mandated by RFC 6455 §4.2.2 for Sec-WebSocket-Accept.
	"encoding/base64"
	"strings"
)

// keyGUID is the fixed GUID appended to the client key per RFC 6455 §1.3.
const keyGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// ComputeAcceptKey returns the Sec-WebSocket-Accept value for a client
// Sec-WebSocket-Key: base64(SHA-1(key + keyGUID)) per RFC 6455 §4.2.2.
func ComputeAcceptKey(key string) string {
	h := sha1.New()
	h.Write([]byte(key))
	h.Write([]byte(keyGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// GenerateKey returns a Sec-WebSocket-Key: 16 bytes from crypto/rand,
// encoded with standard base64 (RFC 6455 §4.1).
func GenerateKey() (string, error) {
	var p [16]byte
	if _, err := rand.Read(p[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(p[:]), nil
}

// IsValidKey reports whether key is a well-formed Sec-WebSocket-Key:
// a standard base64 encoding that decodes to exactly 16 bytes
// (RFC 6455 §4.2.1 item 5). The length check rejects embedded
// whitespace that base64 decoding would otherwise ignore.
func IsValidKey(key string) bool {
	if len(key) != 24 { // base64.StdEncoding.EncodedLen(16)
		return false
	}
	p, err := base64.StdEncoding.DecodeString(key)
	return err == nil && len(p) == 16
}

// TokenListContains reports whether token appears, ASCII case-insensitively,
// in the comma-separated token lists carried by values. values holds one
// element per header line (as in http.Header["Connection"]); each element is
// a #token list per RFC 7230 §7 with optional whitespace (OWS) around
// elements. An element matches only as a whole token: "keep-alive Upgrade"
// does not contain the token "Upgrade".
func TokenListContains(values []string, token string) bool {
	for _, v := range values {
		for len(v) > 0 {
			var elem string
			if i := strings.IndexByte(v, ','); i >= 0 {
				elem, v = v[:i], v[i+1:]
			} else {
				elem, v = v, ""
			}
			if asciiEqualFold(trimOWS(elem), token) {
				return true
			}
		}
	}
	return false
}

// ParseTokenList splits the comma-separated token lists carried by values
// (one element per header line, e.g. multiple Sec-WebSocket-Protocol
// headers) into individual tokens, trimming OWS and dropping empty list
// elements. Token case is preserved: subprotocol names are case-sensitive
// (RFC 6455 §4.1).
func ParseTokenList(values []string) []string {
	var tokens []string
	for _, v := range values {
		for len(v) > 0 {
			var elem string
			if i := strings.IndexByte(v, ','); i >= 0 {
				elem, v = v[:i], v[i+1:]
			} else {
				elem, v = v, ""
			}
			if elem = trimOWS(elem); elem != "" {
				tokens = append(tokens, elem)
			}
		}
	}
	return tokens
}

// SelectSubprotocol returns the negotiated subprotocol: the first protocol
// in the server's preference order that the client also offered, or "" when
// there is no intersection. Semantics follow gorilla's Upgrader.Subprotocols
// godoc: the server "negotiates a subprotocol by selecting the first match
// in this list with a protocol requested by the client"; on no match, no
// protocol is negotiated. Comparison is case-sensitive (RFC 6455 §4.1).
func SelectSubprotocol(serverPreference, clientOffered []string) string {
	for _, s := range serverPreference {
		for _, c := range clientOffered {
			if s == c {
				return s
			}
		}
	}
	return ""
}

// trimOWS trims optional whitespace (SP / HTAB, RFC 7230 §3.2.3) from both
// ends of s.
func trimOWS(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

// asciiEqualFold reports whether s and t are equal under ASCII-only case
// folding. Unlike strings.EqualFold it never folds non-ASCII bytes, matching
// RFC 7230 token rules (tokens are ASCII; e.g. U+212A KELVIN SIGN must not
// match "k").
func asciiEqualFold(s, t string) bool {
	if len(s) != len(t) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if lowerASCII(s[i]) != lowerASCII(t[i]) {
			return false
		}
	}
	return true
}

// lowerASCII returns the ASCII lowercase of b; non-letters pass through.
func lowerASCII(b byte) byte {
	if 'A' <= b && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}
