package httphead

import "testing"

func TestAcceptDeflateResponse(t *testing.T) {
	tests := []struct {
		name   string
		exts   []Extension
		want   DeflateParams
		wantOK bool
	}{
		{
			"full echo: both no_context_takeover",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{
				flag("server_no_context_takeover"), flag("client_no_context_takeover"),
			}}},
			DeflateParams{ServerNoContextTakeover: true, ClientNoContextTakeover: true},
			true,
		},
		{
			"server_no_context_takeover only",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{flag("server_no_context_takeover")}}},
			DeflateParams{ServerNoContextTakeover: true},
			true,
		},
		{
			"snct + server_max_window_bits=15 (tolerated)",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{
				flag("server_no_context_takeover"), val("server_max_window_bits", "15"),
			}}},
			DeflateParams{ServerNoContextTakeover: true, ServerMaxWindowBits: 15},
			true,
		},
		{
			"snct + server_max_window_bits=10 (tolerated)",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{
				flag("server_no_context_takeover"), val("server_max_window_bits", "10"),
			}}},
			DeflateParams{ServerNoContextTakeover: true, ServerMaxWindowBits: 10},
			true,
		},
		{
			"reject: missing server_no_context_takeover (bare)",
			[]Extension{{Name: DeflateExtension}},
			DeflateParams{}, false,
		},
		{
			"reject: client_no_context_takeover without server_no_context_takeover",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{flag("client_no_context_takeover")}}},
			DeflateParams{}, false,
		},
		{
			"reject: client_max_window_bits valueless",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{
				flag("server_no_context_takeover"), flag("client_max_window_bits"),
			}}},
			DeflateParams{}, false,
		},
		{
			"reject: client_max_window_bits valued",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{
				flag("server_no_context_takeover"), val("client_max_window_bits", "12"),
			}}},
			DeflateParams{}, false,
		},
		{
			"reject: unknown parameter",
			[]Extension{{Name: DeflateExtension, Params: []ExtensionParam{
				flag("server_no_context_takeover"), flag("x-bogus"),
			}}},
			DeflateParams{}, false,
		},
		{
			"reject: two extension elements",
			[]Extension{
				{Name: DeflateExtension, Params: []ExtensionParam{flag("server_no_context_takeover")}},
				{Name: DeflateExtension, Params: []ExtensionParam{flag("server_no_context_takeover")}},
			},
			DeflateParams{}, false,
		},
		{
			"reject: wrong extension name",
			[]Extension{{Name: "x-webkit-deflate-frame", Params: []ExtensionParam{flag("server_no_context_takeover")}}},
			DeflateParams{}, false,
		},
		{
			"reject: empty element list",
			nil,
			DeflateParams{}, false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := AcceptDeflateResponse(tt.exts)
			if ok != tt.wantOK {
				t.Fatalf("AcceptDeflateResponse ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && got != tt.want {
				t.Fatalf("AcceptDeflateResponse params = %+v, want %+v", got, tt.want)
			}
		})
	}
}
