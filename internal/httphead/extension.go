package httphead

import (
	"errors"
	"strconv"
	"strings"
)

// DeflateExtension is the RFC 7692 permessage-deflate extension name
const DeflateExtension = "permessage-deflate"

var errMalformedExtension = errors.New("websocket: malformed Sec-WebSocket-Extensions header")

// Extension is one parsed Sec-WebSocket-Extensions entry with its parameters
type Extension struct {
	Name   string
	Params []ExtensionParam
}

// ExtensionParam is a single name=value parameter of an Extension. HasValue
// distinguishes a valueless flag from an empty value.
type ExtensionParam struct {
	Name     string
	Value    string
	HasValue bool
}

// ParseExtensions parses the Sec-WebSocket-Extensions header field values into
// an ordered list of extensions, subject to the handshake list limits
func ParseExtensions(values []string) ([]Extension, error) {
	if err := checkHeaderListBytes(values); err != nil {
		return nil, err
	}
	var exts []Extension
	params := 0
	for _, v := range values {
		s := extScanner{s: v}
		if err := s.parseInto(&exts, &params); err != nil {
			return nil, err
		}
	}
	return exts, nil
}

type extScanner struct {
	s string
	i int
}

func (p *extScanner) skipOWS() {
	for p.i < len(p.s) && (p.s[p.i] == ' ' || p.s[p.i] == '\t') {
		p.i++
	}
}

func (p *extScanner) readToken() string {
	start := p.i
	for p.i < len(p.s) && isTokenChar(p.s[p.i]) {
		p.i++
	}
	return p.s[start:p.i]
}

// readQuotedString consumes a quoted-string from the opening quote and returns
// its unescaped contents, enforcing the RFC 7230 quoted-pair and qdtext grammars
func (p *extScanner) readQuotedString() (string, error) {
	p.i++
	start := p.i
	var b strings.Builder
	for p.i < len(p.s) {
		c := p.s[p.i]
		switch {
		case c == '"':
			value := p.s[start:p.i]
			p.i++
			if b.Len() == 0 {
				return value, nil
			}
			b.WriteString(value)
			return b.String(), nil
		case c == '\\':
			b.WriteString(p.s[start:p.i])
			p.i++
			if p.i >= len(p.s) {
				return "", errMalformedExtension
			}
			q := p.s[p.i]
			if q != '\t' && q != ' ' && (q < 0x21 || q > 0x7e) && q < 0x80 {
				return "", errMalformedExtension
			}
			b.WriteByte(q)
			p.i++
			start = p.i
		case c == '\t' || c == ' ' || c == 0x21 ||
			(c >= 0x23 && c <= 0x5b) || (c >= 0x5d && c <= 0x7e) || c >= 0x80:
			p.i++
		default:
			return "", errMalformedExtension
		}
	}
	return "", errMalformedExtension
}

func (p *extScanner) parseInto(exts *[]Extension, params *int) error {
	for {
		p.skipOWS()
		if p.i >= len(p.s) {
			return nil
		}
		if p.s[p.i] == ',' {
			p.i++
			continue
		}
		name := p.readToken()
		if name == "" {
			return errMalformedExtension
		}
		if len(*exts) == MaxExtensions {
			return ErrHeaderListLimit
		}
		ext := Extension{Name: name}
		for {
			p.skipOWS()
			if p.i >= len(p.s) {
				break
			}
			if p.s[p.i] == ',' {
				p.i++
				break
			}
			if p.s[p.i] != ';' {
				return errMalformedExtension
			}
			p.i++
			p.skipOWS()
			pname := p.readToken()
			if pname == "" {
				return errMalformedExtension
			}
			if *params == MaxExtensionParams {
				return ErrHeaderListLimit
			}
			param := ExtensionParam{Name: pname}
			p.skipOWS()
			if p.i < len(p.s) && p.s[p.i] == '=' {
				p.i++
				p.skipOWS()
				if p.i >= len(p.s) {
					return errMalformedExtension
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
						return errMalformedExtension
					}
					param.Value, param.HasValue = val, true
				}
			}
			(*params)++
			ext.Params = append(ext.Params, param)
		}
		*exts = append(*exts, ext)
	}
}

func isTokenChar(b byte) bool {
	switch b {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

// DeflateOffer holds the parameters of one permessage-deflate offer
type DeflateOffer struct {
	ServerNoContextTakeover    bool
	ClientNoContextTakeover    bool
	ServerMaxWindowBits        int
	ClientMaxWindowBits        int
	ClientMaxWindowBitsPresent bool
}

// ParseDeflateOffer validates one permessage-deflate extension instance and
// extracts its parameters, strict per RFC 7692: each parameter at most once, the
// no_context_takeover flags valueless, server_max_window_bits valued, and any
// unrecognized parameter rejects the whole offer (ok=false)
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
				return DeflateOffer{}, false
			}
			n, ok := parseWindowBits(param.Value)
			if !ok {
				return DeflateOffer{}, false
			}
			sawSMWB, o.ServerMaxWindowBits = true, n
		case "client_max_window_bits":
			// May legally appear valueless (signals the client accepts a custom
			// window), so presence is tracked separately from the value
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
			return DeflateOffer{}, false
		}
	}
	return o, true
}

// parseWindowBits parses a max_window_bits value: a 1-2 digit decimal in 8..15
// with no leading zero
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

// DeflateConfig is the server-side permessage-deflate policy applied when
// negotiating an offer
type DeflateConfig struct {
	ServerNoContextTakeover    bool
	ClientNoContextTakeover    bool
	ServerMaxWindowBits        int
	ClientMaxWindowBits        int
	DeclineReducedServerWindow bool
}

// DeflateParams is the agreed permessage-deflate configuration for a connection
type DeflateParams struct {
	ServerNoContextTakeover bool
	ClientNoContextTakeover bool
	ServerMaxWindowBits     int
	ClientMaxWindowBits     int
}

// NegotiateDeflate (server side) accepts the first valid permessage-deflate
// offer in order, returning the agreed parameters and the matching
// Sec-WebSocket-Extensions response value. An offer requesting a sub-15-bit
// server window is skipped when cfg.DeclineReducedServerWindow is set
func NegotiateDeflate(offers []Extension, cfg DeflateConfig) (DeflateParams, string, bool) {
	for _, ext := range offers {
		if ext.Name != DeflateExtension {
			continue
		}
		offer, ok := ParseDeflateOffer(ext)
		if !ok {
			continue
		}
		if cfg.DeclineReducedServerWindow && offer.ServerMaxWindowBits != 0 && offer.ServerMaxWindowBits < 15 {
			continue
		}
		params := acceptDeflate(offer, cfg)
		return params, buildDeflateResponse(params), true
	}
	return DeflateParams{}, "", false
}

// acceptDeflate merges offer and config: no-context-takeover if either side
// asks, each window-bits value the min of offered and configured (default 15
// encoded as 0), and a reduced client window only when the client signaled it accepts one
func acceptDeflate(offer DeflateOffer, cfg DeflateConfig) DeflateParams {
	var p DeflateParams

	p.ServerNoContextTakeover = offer.ServerNoContextTakeover || cfg.ServerNoContextTakeover
	p.ClientNoContextTakeover = offer.ClientNoContextTakeover || cfg.ClientNoContextTakeover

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

// OfferDeflate builds the Sec-WebSocket-Extensions value for the given params
func OfferDeflate(p DeflateParams) string { return buildDeflateResponse(p) }

// AcceptDeflateResponse (client side) validates the server's chosen extensions
// The client only offers a stateless server side and a full client window, so it
// requires exactly permessage-deflate with server_no_context_takeover and rejects
// any server-imposed client_max_window_bits
func AcceptDeflateResponse(exts []Extension) (DeflateParams, bool) {
	if len(exts) != 1 || exts[0].Name != DeflateExtension {
		return DeflateParams{}, false
	}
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
