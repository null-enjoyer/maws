package httphead

import (
	"errors"
	"strconv"
	"strings"
)

const DeflateExtension = "permessage-deflate"

var errMalformedExtension = errors.New("websocket: malformed Sec-WebSocket-Extensions header")

type Extension struct {
	Name   string
	Params []ExtensionParam
}

type ExtensionParam struct {
	Name     string
	Value    string
	HasValue bool
}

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

func (p *extScanner) readQuotedString() (string, error) {
	p.i++
	var b strings.Builder
	for p.i < len(p.s) {
		c := p.s[p.i]
		switch {
		case c == '"':
			p.i++
			return b.String(), nil
		case c == '\\':
			p.i++
			if p.i >= len(p.s) {
				return "", errMalformedExtension
			}
			q := p.s[p.i]
			if q != '\t' && q != ' ' && !(q >= 0x21 && q <= 0x7e) && q < 0x80 {
				return "", errMalformedExtension
			}
			b.WriteByte(q)
			p.i++
		case c == '\t' || c == ' ' || c == 0x21 ||
			(c >= 0x23 && c <= 0x5b) || (c >= 0x5d && c <= 0x7e) || c >= 0x80:
			b.WriteByte(c)
			p.i++
		default:
			return "", errMalformedExtension
		}
	}
	return "", errMalformedExtension
}

func (p *extScanner) parseInto(exts *[]Extension) error {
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

type DeflateOffer struct {
	ServerNoContextTakeover    bool
	ClientNoContextTakeover    bool
	ServerMaxWindowBits        int
	ClientMaxWindowBits        int
	ClientMaxWindowBitsPresent bool
}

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

type DeflateConfig struct {
	ServerNoContextTakeover    bool
	ClientNoContextTakeover    bool
	ServerMaxWindowBits        int
	ClientMaxWindowBits        int
	DeclineReducedServerWindow bool
}

type DeflateParams struct {
	ServerNoContextTakeover bool
	ClientNoContextTakeover bool
	ServerMaxWindowBits     int
	ClientMaxWindowBits     int
}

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

func OfferDeflate(p DeflateParams) string { return buildDeflateResponse(p) }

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
