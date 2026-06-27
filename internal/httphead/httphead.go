// Package httphead parses and builds the HTTP headers used in the WebSocket
// opening handshake: the Sec-WebSocket-Key/Accept exchange, comma-separated
// token lists, subprotocol selection, and Sec-WebSocket-Extensions.
package httphead

import (
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"strings"
)

// keyGUID is the fixed magic string RFC 6455 appends to Sec-WebSocket-Key
// before hashing to derive the Sec-WebSocket-Accept value.
const keyGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// ComputeAcceptKey derives the Sec-WebSocket-Accept value from the client's
// Sec-WebSocket-Key per RFC 6455: base64(SHA1(key + keyGUID)).
func ComputeAcceptKey(key string) string {
	h := sha1.New()
	h.Write([]byte(key))
	h.Write([]byte(keyGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func GenerateKey() (string, error) {
	var p [16]byte
	if _, err := rand.Read(p[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(p[:]), nil
}

func IsValidKey(key string) bool {
	if len(key) != 24 {
		return false
	}
	p, err := base64.StdEncoding.DecodeString(key)
	return err == nil && len(p) == 16
}

// TokenListContains reports whether token appears (case-insensitively) in the
// values, which may be several occurrences of one header field each holding a
// comma-separated list, so it iterates both the slice and each comma split.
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

func trimOWS(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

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

func lowerASCII(b byte) byte {
	if 'A' <= b && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}
