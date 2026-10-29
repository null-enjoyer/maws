package httphead

import (
	"errors"
	"strings"
	"testing"
)

func TestParseTokenListLimits(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		count  int
	}{
		{"token-boundary", []string{strings.Repeat("a,", MaxTokenListTokens)}, MaxTokenListTokens},
		{"token-excess", []string{strings.Repeat("a,", MaxTokenListTokens), "b"}, -1},
		{"byte-boundary", []string{strings.Repeat("a", MaxHeaderListBytes)}, 1},
		{"byte-excess", []string{strings.Repeat("a", MaxHeaderListBytes+1)}, -1},
		{"split-byte-boundary", []string{strings.Repeat("a", MaxHeaderListBytes-2), "b"}, 2},
		{"split-byte-excess", []string{strings.Repeat("a", MaxHeaderListBytes-1), "b"}, -1},
		{"empty-field-excess", make([]string, MaxHeaderListBytes+2), -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tokens, err := ParseTokenList(tt.values)
			if tt.count < 0 {
				if tokens != nil || !errors.Is(err, ErrHeaderListLimit) {
					t.Fatalf("got %d tokens, %v, want nil, ErrHeaderListLimit", len(tokens), err)
				}
			} else if err != nil || len(tokens) != tt.count {
				t.Fatalf("got %d tokens, %v, want %d, nil", len(tokens), err, tt.count)
			}
		})
	}
}

func TestParseExtensionsLimits(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		count  int
	}{
		{"extension-boundary", []string{strings.Repeat("a,", MaxExtensions)}, MaxExtensions},
		{"extension-excess", []string{strings.Repeat("a,", MaxExtensions), "b"}, -1},
		{"param-boundary", []string{"a" + strings.Repeat(";b", MaxExtensionParams)}, 1},
		{"param-excess", []string{"a" + strings.Repeat(";b", MaxExtensionParams+1)}, -1},
		{"aggregate-param-boundary", []string{strings.Repeat("a;b;b;b;b,", MaxExtensions)}, MaxExtensions},
		{"aggregate-param-excess", []string{"a;b;b;b;b;b," + strings.Repeat("a;b;b;b;b,", MaxExtensions-1)}, -1},
		{"byte-boundary", []string{"a; b=\"" + strings.Repeat("x", MaxHeaderListBytes-7) + "\""}, 1},
		{"byte-excess", []string{"a; b=\"" + strings.Repeat("x", MaxHeaderListBytes-6) + "\""}, -1},
		{"split-byte-excess", []string{strings.Repeat("a", MaxHeaderListBytes-1), "b"}, -1},
		{"empty-field-excess", make([]string, MaxHeaderListBytes+2), -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exts, err := ParseExtensions(tt.values)
			if tt.count < 0 {
				if exts != nil || !errors.Is(err, ErrHeaderListLimit) {
					t.Fatalf("got %d extensions, %v, want nil, ErrHeaderListLimit", len(exts), err)
				}
			} else if err != nil || len(exts) != tt.count {
				t.Fatalf("got %d extensions, %v, want %d, nil", len(exts), err, tt.count)
			}
		})
	}
}
