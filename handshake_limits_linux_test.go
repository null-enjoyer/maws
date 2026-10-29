//go:build linux

package maws

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/null-enjoyer/maws/internal/httphead"
)

func TestEngineHandshakeListLimitsBeforeHijack(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for _, tt := range []struct{ header, value string }{
		{"Sec-WebSocket-Protocol", strings.Repeat("a,", httphead.MaxTokenListTokens+1)},
		{"Sec-WebSocket-Extensions", "a" + strings.Repeat(";b", httphead.MaxExtensionParams+1)},
	} {
		t.Run(tt.header, func(t *testing.T) {
			r := newUpgradeRequest(t)
			r.Header.Set(tt.header, tt.value)
			rec := httptest.NewRecorder()
			e.Handler().ServeHTTP(rec, r)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("HTTP %d, want 400 before hijack", rec.Code)
			}
		})
	}
}
