// Sec-WebSocket-Extensions parsing and permessage-deflate negotiation for the
// handshake. This file adds to package httphead:
//
//   - A generic RFC 6455 §9.1 extension-list parser (ParseExtensions) that
//     understands the extension grammar: comma-separated extensions, each a
//     token plus ";"-separated parameters whose values may be tokens OR
//     quoted-strings (with escaping).
//   - RFC 7692 §7 permessage-deflate offer validation (ParseDeflateOffer).
//   - The pure-function negotiation core (NegotiateDeflate) that picks the
//     first acceptable offer and produces the agreed parameters plus the
//     RFC 7692 §5.1 response header value.
//
// This is handshake-time code (once per connection), not hot-path: it favours
// clarity and robustness, but avoids gratuitous allocation (token values alias
// the input string; duplicate detection uses booleans, not a map) and takes no
// interface parameters on the parse path. The conn/handshake wiring lives in
// S3.3; this file is the parser + negotiator only, with no codec.
//
// Cross-checked against gorilla/websocket v1.5.3 (clean-room, black-box probes
// in internal/spike/gorillabench/probe_deflate_*_test.go): gorilla's client
// offer and its accepting server response are both, verbatim,
//
//	permessage-deflate; server_no_context_takeover; client_no_context_takeover
//
// NegotiateDeflate produces exactly that string for the gorilla-compatible
// configuration (DeflateConfig forcing both no-context-takeover, no window
// bits). maws intentionally supports more than gorilla (window bits and
// context takeover, SPEC §4 / delta 2) and, unlike gorilla, validates offers
// per RFC 7692 §7 instead of ignoring all parameters.
package httphead

import (
	"errors"
	"strconv"
	"strings"
)

// DeflateExtension is the registered extension name for permessage-deflate
// (RFC 7692 §7). Extension names are matched case-sensitively against this
// registered identifier.
const DeflateExtension = "permessage-deflate"

// errMalformedExtension is returned by ParseExtensions when the
// Sec-WebSocket-Extensions value violates the RFC 6455 §9.1 grammar
// (illegal token, "=" with no value, unterminated/illegal quoted-string).
// The whole header is rejected; the caller declines extension negotiation.
var errMalformedExtension = errors.New("websocket: malformed Sec-WebSocket-Extensions header")

// Extension is one parsed element of a Sec-WebSocket-Extensions header
// (RFC 6455 §9.1): an extension token plus its ordered parameter list.
type Extension struct {
	Name   string
	Params []ExtensionParam
}

// ExtensionParam is one extension parameter (RFC 6455 §9.1):
//
//	extension-param = token [ "=" ( token | quoted-string ) ]
//
// Value holds the parameter value after quoted-string unescaping. HasValue
// distinguishes a valueless parameter (`x`) from one with an explicit value,
// including an empty value (`x=""`): for the former HasValue is false, for the
// latter HasValue is true and Value is "".
type ExtensionParam struct {
	Name     string
	Value    string
	HasValue bool
}

// ParseExtensions parses Sec-WebSocket-Extensions header value lines (one
// element per http.Header slice entry, e.g. http.Header["Sec-Websocket-Extensions"])
// into a single ordered extension list per RFC 6455 §9.1. Multiple header lines
// are treated as one comma-joined list (RFC 7230 §3.2.2).
//
// Optional whitespace (OWS) around list commas, the ";" parameter separator,
// the "=" sign, and values is tolerated, and empty list elements (RFC 7230 §7
// legacy commas) are skipped. Parameter values may be tokens or quoted-strings;
// quoted-pair escapes (\X) are unescaped into Value.
//
// It returns errMalformedExtension on any structural (grammar) violation: an
// empty/illegal extension token, an illegal parameter name, an "=" with no
// following token or quoted-string, an unterminated quoted-string, or an
// illegal byte inside a quoted-string or escape. Semantic validity of a
// specific extension's parameters (e.g. permessage-deflate) is not checked
// here; see ParseDeflateOffer.
func ParseExtensions(values []string) ([]Extension, error) {
	var exts []Extension
	for _, v := range values {
		s := extScanner{s: v}
		if err := s.parseInto(&exts); err != nil {
			return nil, err
		}
	}
	return exts, nil
}

// extScanner is a single-pass cursor over one header value string.
type extScanner struct {
	s string
	i int
}

func (p *extScanner) skipOWS() {
	for p.i < len(p.s) && (p.s[p.i] == ' ' || p.s[p.i] == '\t') {
		p.i++
	}
}

// readToken consumes a run of token characters (RFC 7230 tchar) at the cursor
// and returns it; it returns "" if the cursor is not at a token character.
func (p *extScanner) readToken() string {
	start := p.i
	for p.i < len(p.s) && isTokenChar(p.s[p.i]) {
		p.i++
	}
	return p.s[start:p.i]
}

// readQuotedString consumes a quoted-string at the cursor (which must be at the
// opening DQUOTE) and returns the unescaped contents. RFC 7230 §3.2.6:
//
//	quoted-string = DQUOTE *( qdtext / quoted-pair ) DQUOTE
//	qdtext        = HTAB / SP / %x21 / %x23-5B / %x5D-7E / obs-text
//	quoted-pair   = "\" ( HTAB / SP / VCHAR / obs-text )
//	obs-text      = %x80-FF
func (p *extScanner) readQuotedString() (string, error) {
	p.i++ // consume opening DQUOTE
	var b strings.Builder
	for p.i < len(p.s) {
		c := p.s[p.i]
		switch {
		case c == '"':
			p.i++ // consume closing DQUOTE
			return b.String(), nil
		case c == '\\':
			p.i++
			if p.i >= len(p.s) {
				return "", errMalformedExtension // dangling escape
			}
			q := p.s[p.i]
			// quoted-pair payload: HTAB / SP / VCHAR (%x21-7E) / obs-text (%x80-FF)
			if q != '\t' && q != ' ' && !(q >= 0x21 && q <= 0x7e) && q < 0x80 {
				return "", errMalformedExtension
			}
			b.WriteByte(q)
			p.i++
		case c == '\t' || c == ' ' || c == 0x21 ||
			(c >= 0x23 && c <= 0x5b) || (c >= 0x5d && c <= 0x7e) || c >= 0x80:
			// qdtext
			b.WriteByte(c)
			p.i++
		default:
			// bare control char (or other illegal byte) inside the string
			return "", errMalformedExtension
		}
	}
	return "", errMalformedExtension // unterminated quoted-string
}

// parseInto parses the extension-list in p and appends each extension to *exts.
func (p *extScanner) parseInto(exts *[]Extension) error {
	for {
		p.skipOWS()
		if p.i >= len(p.s) {
			return nil
		}
		if p.s[p.i] == ',' {
			p.i++ // empty list element (RFC 7230 §7) — skip
			continue
		}
		name := p.readToken()
		if name == "" {
			return errMalformedExtension // expected an extension token
		}
		ext := Extension{Name: name}
		// *( ";" extension-param )
		for {
			p.skipOWS()
			if p.i >= len(p.s) {
				break
			}
			if p.s[p.i] == ',' {
				p.i++ // end of this extension element
				break
			}
			if p.s[p.i] != ';' {
				return errMalformedExtension // expected ';' or ',' after extension/param
			}
			p.i++ // consume ';'
			p.skipOWS()
			pname := p.readToken()
			if pname == "" {
				return errMalformedExtension // expected a parameter name
			}
			param := ExtensionParam{Name: pname}
			p.skipOWS()
			if p.i < len(p.s) && p.s[p.i] == '=' {
				p.i++ // consume '='
				p.skipOWS()
				if p.i >= len(p.s) {
					return errMalformedExtension // '=' with no value
				}
				if p.s[p.i] == '"' {
					val, err := p.readQuotedString()
					if err != nil {
						return err
					}
					param.Value, param.HasValue = val, true
				} else {
					val := p.readToken()
					if val == "" {
						return errMalformedExtension // '=' not followed by token/quoted-string
					}
					param.Value, param.HasValue = val, true
				}
			}
			ext.Params = append(ext.Params, param)
		}
		*exts = append(*exts, ext)
	}
}

// isTokenChar reports whether b is an RFC 7230 §3.2.6 token character (tchar).
func isTokenChar(b byte) bool {
	switch b {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

// DeflateOffer is a validated permessage-deflate offer (RFC 7692 §7) extracted
// from one Sec-WebSocket-Extensions extension element.
//
// ServerMaxWindowBits is 0 when the server_max_window_bits parameter was
// absent, otherwise the offered value in 8..15.
//
// ClientMaxWindowBitsPresent reports whether client_max_window_bits appeared at
// all. When it is true, ClientMaxWindowBits is the offered value in 8..15, or 0
// for the valueless form (which means "I support client_max_window_bits", i.e.
// the client can be told to use a window up to 15).
type DeflateOffer struct {
	ServerNoContextTakeover    bool
	ClientNoContextTakeover    bool
	ServerMaxWindowBits        int
	ClientMaxWindowBits        int
	ClientMaxWindowBitsPresent bool
}

// ParseDeflateOffer validates one extension element as a permessage-deflate
// offer per RFC 7692 §7 and returns the extracted offer with ok=true. It
// returns ok=false (the offer is rejected, and the caller falls back to the
// next offer) when:
//
//   - ext.Name is not "permessage-deflate";
//   - any parameter name is unknown to permessage-deflate;
//   - any parameter appears more than once;
//   - server_no_context_takeover or client_no_context_takeover carries a value
//     (they are valueless);
//   - server_max_window_bits has no value, or a value outside 8..15, or a
//     value with a leading zero / non-digit;
//   - client_max_window_bits has a value outside 8..15 (the valueless form is
//     accepted).
//
// Per RFC 7692 §7 an invalid offer is rejected, not a fatal error.
func ParseDeflateOffer(ext Extension) (DeflateOffer, bool) {
	if ext.Name != DeflateExtension {
		return DeflateOffer{}, false
	}
	var (
		o                                  DeflateOffer
		sawSNCT, sawCNCT, sawSMWB, sawCMWB bool
	)
	for _, param := range ext.Params {
		switch param.Name {
		case "server_no_context_takeover":
			if sawSNCT || param.HasValue {
				return DeflateOffer{}, false
			}
			sawSNCT, o.ServerNoContextTakeover = true, true
		case "client_no_context_takeover":
			if sawCNCT || param.HasValue {
				return DeflateOffer{}, false
			}
			sawCNCT, o.ClientNoContextTakeover = true, true
		case "server_max_window_bits":
			if sawSMWB || !param.HasValue {
				return DeflateOffer{}, false // must carry a value in an offer
			}
			n, ok := parseWindowBits(param.Value)
			if !ok {
				return DeflateOffer{}, false
			}
			sawSMWB, o.ServerMaxWindowBits = true, n
		case "client_max_window_bits":
			if sawCMWB {
				return DeflateOffer{}, false
			}
			sawCMWB, o.ClientMaxWindowBitsPresent = true, true
			if param.HasValue {
				n, ok := parseWindowBits(param.Value)
				if !ok {
					return DeflateOffer{}, false
				}
				o.ClientMaxWindowBits = n
			}
		default:
			return DeflateOffer{}, false // unknown parameter — reject this offer
		}
	}
	return o, true
}

// parseWindowBits parses a permessage-deflate window-bits value: a decimal
// integer without a leading zero, sign, or whitespace, in 8..15 (RFC 7692
// §7.1.2). It returns ok=false otherwise.
func parseWindowBits(s string) (int, bool) {
	if len(s) == 0 || len(s) > 2 || s[0] == '0' {
		return 0, false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	if n < 8 || n > 15 {
		return 0, false
	}
	return n, true
}

// DeflateConfig expresses a server's permessage-deflate negotiation policy for
// NegotiateDeflate. The zero value accepts the client's offer as-is: it forces
// nothing and uses the default 32 KiB (15-bit) window in both directions when
// the offer permits, i.e. full context takeover unless the offer declined it.
//
// To reproduce gorilla/websocket's negotiation, set ServerNoContextTakeover and
// ClientNoContextTakeover to true and leave the window-bits fields zero.
//
// NOTE (window bits): these fields are negotiation mechanism only. Whether the
// codec can actually honor a reduced window is a codec-capability question
// decided in S3.4 (stdlib compress/flate always compresses with a 32 KiB
// window; see ADR-0002). A server that cannot emit a reduced server->client
// window must set DeclineReducedServerWindow so NegotiateDeflate skips any
// offer that would constrain it, rather than advertising a window it would
// then violate (RFC 7692 §7.1.2).
type DeflateConfig struct {
	// ServerNoContextTakeover, if true, makes the response advertise
	// server_no_context_takeover regardless of the offer.
	ServerNoContextTakeover bool
	// ClientNoContextTakeover, if true, makes the response advertise
	// client_no_context_takeover, forcing the client to disable context
	// takeover on the client->server stream.
	ClientNoContextTakeover bool
	// ServerMaxWindowBits, if non-zero (8..15), caps the server->client LZ77
	// window; the negotiated value is the smaller of this and any offered
	// server_max_window_bits.
	ServerMaxWindowBits int
	// ClientMaxWindowBits, if non-zero (8..15), is the largest window the
	// server asks the client to use; it is emitted only when the offer
	// included client_max_window_bits, and is clamped to any offered value.
	ClientMaxWindowBits int
	// DeclineReducedServerWindow, when true, makes NegotiateDeflate DECLINE
	// (skip, falling through to the next offer) any offer whose
	// server_max_window_bits requests a server->client window below 15 bits.
	// maws sets this because stdlib compress/flate cannot emit a
	// reduced-window stream: agreeing to a smaller server window would put a
	// non-compliant stream on the wire (RFC 7692 §7.1.2 / ADR-0002). An offer
	// of server_max_window_bits=15 (or no server_max_window_bits at all) is
	// always honorable and is not declined.
	DeclineReducedServerWindow bool
}

// DeflateParams holds the agreed permessage-deflate parameters after a
// successful negotiation. A window-bits field of 0 means the default 15-bit
// (32 KiB) window applies and is not emitted in the response header.
type DeflateParams struct {
	ServerNoContextTakeover bool
	ClientNoContextTakeover bool
	ServerMaxWindowBits     int // 0 = default (15); else 8..15
	ClientMaxWindowBits     int // 0 = default (15); else 8..15
}

// NegotiateDeflate iterates the client's extension offers in order and accepts
// the first valid permessage-deflate offer (fallback iteration: first
// acceptable wins; invalid permessage-deflate offers and non-deflate extensions
// are skipped), applying cfg per the RFC 7692 §5.1 acceptance rules. On
// acceptance it returns the agreed parameters, the response Sec-WebSocket-
// Extensions value, and ok=true. If no offer is acceptable it returns the zero
// params, "", and ok=false.
//
// offers is the parsed extension list from ParseExtensions; pass a parse error
// from ParseExtensions as a non-negotiation (decline) rather than calling this.
func NegotiateDeflate(offers []Extension, cfg DeflateConfig) (DeflateParams, string, bool) {
	for _, ext := range offers {
		if ext.Name != DeflateExtension {
			continue
		}
		offer, ok := ParseDeflateOffer(ext)
		if !ok {
			continue // invalid permessage-deflate offer — fall back to the next
		}
		// Decline an offer that requests a server->client window the server
		// cannot honor (RFC 7692 §7.1.2 / ADR-0002): rather than respond with a
		// window it would violate, fall through to the next offer (and, if none
		// is acceptable, decline permessage-deflate entirely).
		if cfg.DeclineReducedServerWindow && offer.ServerMaxWindowBits != 0 && offer.ServerMaxWindowBits < 15 {
			continue
		}
		params := acceptDeflate(offer, cfg)
		return params, buildDeflateResponse(params), true
	}
	return DeflateParams{}, "", false
}

// acceptDeflate computes the agreed parameters for an accepted offer under cfg,
// per RFC 7692 §5.1 / §7.1.
func acceptDeflate(offer DeflateOffer, cfg DeflateConfig) DeflateParams {
	var p DeflateParams

	// Context takeover: honor the offer's request and the server's own policy.
	// Either side asking to disable takeover disables it (and is echoed).
	p.ServerNoContextTakeover = offer.ServerNoContextTakeover || cfg.ServerNoContextTakeover
	p.ClientNoContextTakeover = offer.ClientNoContextTakeover || cfg.ClientNoContextTakeover

	// server_max_window_bits: smallest of the default, the offered cap, and the
	// server's own cap. Emitted only when below the 15-bit default.
	serverBits := 15
	if offer.ServerMaxWindowBits != 0 && offer.ServerMaxWindowBits < serverBits {
		serverBits = offer.ServerMaxWindowBits
	}
	if cfg.ServerMaxWindowBits != 0 && cfg.ServerMaxWindowBits < serverBits {
		serverBits = cfg.ServerMaxWindowBits
	}
	if serverBits != 15 {
		p.ServerMaxWindowBits = serverBits
	}

	// client_max_window_bits: only when the offer included the parameter
	// (RFC 7692 §7.1.2.2 MUST NOT include it otherwise). The value is the
	// smaller of the offered cap (15 for the valueless form) and the server's
	// requested cap. Emitted only when below the 15-bit default.
	if offer.ClientMaxWindowBitsPresent {
		clientBits := 15
		if offer.ClientMaxWindowBits != 0 {
			clientBits = offer.ClientMaxWindowBits
		}
		if cfg.ClientMaxWindowBits != 0 && cfg.ClientMaxWindowBits < clientBits {
			clientBits = cfg.ClientMaxWindowBits
		}
		if clientBits != 15 {
			p.ClientMaxWindowBits = clientBits
		}
	}
	return p
}

// OfferDeflate renders a client's permessage-deflate offer (the
// Sec-WebSocket-Extensions request value) from the parameters the client wants
// to advertise. The wire form is identical to the server response renderer —
// permessage-deflate offers and accepting responses share the RFC 7692 §5.1
// grammar — so for maws's no-context-takeover client (both
// ServerNoContextTakeover and ClientNoContextTakeover set, no window bits) it
// produces, byte-for-byte,
//
//	permessage-deflate; server_no_context_takeover; client_no_context_takeover
//
// matching gorilla/websocket's offer. Rendering through the shared builder keeps
// the offer and the server's accepting response from drifting apart.
func OfferDeflate(p DeflateParams) string { return buildDeflateResponse(p) }

// AcceptDeflateResponse validates the SERVER'S permessage-deflate response to a
// client offer (RFC 7692 §5.1, response direction) and returns the agreed
// parameters with ok=true. There is no offer-side fallback here: a client made a
// single offer, so the response must be exactly one well-formed permessage-deflate
// element that maws's codec can honor, or the whole handshake is rejected.
//
// exts is the parsed Sec-WebSocket-Extensions response (from ParseExtensions). It
// returns ok=false (the client must fail the connection) when:
//
//   - the response is not exactly one extension element, or its name is not
//     "permessage-deflate";
//   - the element violates the permessage-deflate parameter grammar (unknown or
//     duplicated parameter, malformed window-bits) — reusing ParseDeflateOffer;
//   - server_no_context_takeover is ABSENT: maws's inflater resets a nil
//     dictionary per message, so without it the inbound stream would assume
//     cross-message context the decoder does not keep and corrupt from message 2;
//   - client_max_window_bits is present: it would ask the client to compress with
//     a window below 32 KiB, which stdlib compress/flate cannot emit (ADR-0002).
//
// A server_max_window_bits in 8..15 is accepted: the inflater decodes any window
// the server chose, so a reduced server->client window is harmless to the client.
func AcceptDeflateResponse(exts []Extension) (DeflateParams, bool) {
	if len(exts) != 1 || exts[0].Name != DeflateExtension {
		return DeflateParams{}, false
	}
	// ParseDeflateOffer enforces the shared parameter grammar (no unknown or
	// duplicated parameters, valid window-bits); the offer/response parameter
	// grammar is identical, so it doubles as the response validator here.
	offer, ok := ParseDeflateOffer(exts[0])
	if !ok {
		return DeflateParams{}, false
	}
	if !offer.ServerNoContextTakeover {
		return DeflateParams{}, false
	}
	if offer.ClientMaxWindowBitsPresent {
		return DeflateParams{}, false
	}
	return DeflateParams{
		ServerNoContextTakeover: offer.ServerNoContextTakeover,
		ClientNoContextTakeover: offer.ClientNoContextTakeover,
		ServerMaxWindowBits:     offer.ServerMaxWindowBits,
	}, true
}

// buildDeflateResponse renders the Sec-WebSocket-Extensions response value for
// the agreed parameters, in the RFC 7692 §5.1 form. The parameter order
// (server_no_context_takeover, client_no_context_takeover, server_max_window_bits,
// client_max_window_bits) and the "; " joiner match gorilla/websocket v1.5.3's
// response wire (probe-pinned) so the no-context-takeover default is
// byte-identical. It also renders the client OFFER (see OfferDeflate): the offer
// and accepting-response grammars are identical.
func buildDeflateResponse(p DeflateParams) string {
	var b strings.Builder
	b.WriteString(DeflateExtension)
	if p.ServerNoContextTakeover {
		b.WriteString("; server_no_context_takeover")
	}
	if p.ClientNoContextTakeover {
		b.WriteString("; client_no_context_takeover")
	}
	if p.ServerMaxWindowBits != 0 {
		b.WriteString("; server_max_window_bits=")
		b.WriteString(strconv.Itoa(p.ServerMaxWindowBits))
	}
	if p.ClientMaxWindowBits != 0 {
		b.WriteString("; client_max_window_bits=")
		b.WriteString(strconv.Itoa(p.ClientMaxWindowBits))
	}
	return b.String()
}
