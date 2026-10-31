package httphead

import (
	"crypto/sha1"
	"encoding/base64"
	"math/rand/v2"
	"strings"
	"testing"
)

func TestKeyHelpersMatchStandardEncoding(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	for i := range 4096 {
		data := make([]byte, i%40)
		for j := range data {
			data[j] = byte(rng.Uint32())
		}
		key := string(data)
		if i%2 == 0 {
			key = base64.StdEncoding.EncodeToString(data)
		}
		decoded, err := base64.StdEncoding.DecodeString(key)
		wantValid := len(key) == 24 && err == nil && len(decoded) == 16
		if got := IsValidKey(key); got != wantValid {
			t.Fatalf("IsValidKey(%q) = %v, want %v", key, got, wantValid)
		}
		sum := sha1.Sum([]byte(key + keyGUID))
		if got, want := ComputeAcceptKey(key), base64.StdEncoding.EncodeToString(sum[:]); got != want {
			t.Fatalf("ComputeAcceptKey(%q) = %q, want %q", key, got, want)
		}
		for _, capacity := range []int{7, 64} {
			dst := append(make([]byte, 0, capacity), "prefix:"...)
			got := AppendAcceptKey(dst, key)
			want := "prefix:" + base64.StdEncoding.EncodeToString(sum[:])
			if string(got) != want || string(dst) != "prefix:" {
				t.Fatalf("AppendAcceptKey(%q) = %q, want %q", key, got, want)
			}
		}
	}
}

func TestQuotedExtensionOctets(t *testing.T) {
	for octet := range 256 {
		for _, escaped := range []bool{false, true} {
			prefix := ""
			if escaped {
				prefix = `\`
			}
			v := "left" + prefix + string(byte(octet)) + "right"
			exts, err := ParseExtensions([]string{`x; v="` + v + `"`})
			valid := octet == '\t' || octet >= 0x20 && octet != 0x7f
			if !escaped && (octet == '"' || octet == '\\') {
				continue
			}
			if !valid {
				if err == nil {
					t.Fatalf("accepted octet %x, escaped=%v", octet, escaped)
				}
				continue
			}
			want := "left" + string(byte(octet)) + "right"
			if err != nil || len(exts) != 1 || len(exts[0].Params) != 1 || exts[0].Params[0].Value != want {
				t.Fatalf("octet %x escaped=%v: got %#v, %v, want %q", octet, escaped, exts, err, want)
			}
		}
	}
	for _, v := range []string{"", strings.Repeat("a", 1024), `\a\b`, `\a middle \b tail`, `\"\\`} {
		if _, err := ParseExtensions([]string{`x; v="` + v + `"`}); err != nil {
			t.Fatalf("valid quoted value %q: %v", v, err)
		}
	}
}
