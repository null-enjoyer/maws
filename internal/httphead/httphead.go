// Package httphead parses and builds the HTTP headers used in the WebSocket
// opening handshake: the Sec-WebSocket-Key/Accept exchange, comma-separated
// token lists, subprotocol selection, and Sec-WebSocket-Extensions
package httphead

import (
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"strings"
)

// Handshake list limits bound parsing work and retained token/parameter slices.
// Byte accounting includes one comma between repeated field values.
const (
	MaxHeaderListBytes = 16 << 10
	MaxTokenListTokens = 128
	MaxExtensions      = 32
	MaxExtensionParams = 128
)

// ErrHeaderListLimit reports an oversized handshake header list
var ErrHeaderListLimit = errors.New("websocket: handshake header list exceeds resource limits")

func checkHeaderListBytes(values []string) error {
	remaining := MaxHeaderListBytes
	for i, v := range values {
		if i > 0 {
			remaining--
		}
		if len(v) > remaining {
			return ErrHeaderListLimit
		}
		remaining -= len(v)
	}
	return nil
}

// keyGUID is the fixed RFC 6455 magic appended to Sec-WebSocket-Key before hashing
const keyGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// ComputeAcceptKey derives the Sec-WebSocket-Accept value from the client's
// Sec-WebSocket-Key per RFC 6455: base64(SHA1(key + keyGUID))
func ComputeAcceptKey(key string) string {
	var encoded [28]byte
	return string(AppendAcceptKey(encoded[:0], key))
}

// AppendAcceptKey appends the RFC 6455 accept token to dst
func AppendAcceptKey(dst []byte, key string) []byte {
	sum := acceptKeySum(key)
	return base64.StdEncoding.AppendEncode(dst, sum[:])
}

func acceptKeySum(key string) [sha1.Size]byte {
	if len(key) == 24 {
		var input [24 + len(keyGUID)]byte
		copy(input[:], key)
		copy(input[24:], keyGUID)
		return sha1.Sum(input[:])
	}
	h := sha1.New()
	h.Write([]byte(key))
	h.Write([]byte(keyGUID))
	var sum [sha1.Size]byte
	h.Sum(sum[:0])
	return sum
}

// GenerateKey returns a fresh base64 Sec-WebSocket-Key from 16 random bytes
func GenerateKey() (string, error) {
	var p [16]byte
	if _, err := rand.Read(p[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(p[:]), nil
}

// IsValidKey reports whether key is a base64 encoding of exactly 16 bytes, as
// required for Sec-WebSocket-Key
func IsValidKey(key string) bool {
	if len(key) != 24 {
		return false
	}
	var decoded [18]byte
	n, err := base64.StdEncoding.Decode(decoded[:], []byte(key))
	return err == nil && n == 16
}

// TokenListContains reports whether token appears (case-insensitively) across
// values, each a comma-separated list from one occurrence of a header field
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

// ParseTokenList splits comma-separated header field values into trimmed,
// non-empty tokens in order, subject to the handshake list limits
func ParseTokenList(values []string) ([]string, error) {
	if err := checkHeaderListBytes(values); err != nil {
		return nil, err
	}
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
				if len(tokens) == MaxTokenListTokens {
					return nil, ErrHeaderListLimit
				}
				tokens = append(tokens, elem)
			}
		}
	}
	return tokens, nil
}

// SelectSubprotocol returns the first server-preferred subprotocol also offered
// by the client, or "" when none match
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
