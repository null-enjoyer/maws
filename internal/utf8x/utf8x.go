package utf8x

import "encoding/binary"

const (
	accept uint8 = iota
	tail1
	tail2
	tail3
	leadE0
	leadED
	leadF0
	leadF4
	invalid
)

const asciiHighBits = 0x8080808080808080

type Validator struct {
	state uint8
}

func (v *Validator) Feed(p []byte) bool {
	st := v.state
	if st == invalid {
		return false
	}
	i, n := 0, len(p)
	for i < n {
		c := p[i]
		switch st {
		case accept:
			if c < 0x80 {
				i++
				for n-i >= 8 && binary.LittleEndian.Uint64(p[i:])&asciiHighBits == 0 {
					i += 8
				}
				continue
			}
			switch {
			case 0xC2 <= c && c <= 0xDF:
				st = tail1
			case c == 0xE0:
				st = leadE0
			case c == 0xED:
				st = leadED
			case 0xE1 <= c && c <= 0xEF:
				st = tail2
			case c == 0xF0:
				st = leadF0
			case c == 0xF4:
				st = leadF4
			case 0xF1 <= c && c <= 0xF3:
				st = tail3
			default:
				v.state = invalid
				return false
			}
			i++
		case tail1:
			if c&0xC0 != 0x80 {
				v.state = invalid
				return false
			}
			st = accept
			i++
		case tail2:
			if c&0xC0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case tail3:
			if c&0xC0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail2
			i++
		case leadE0:
			if c < 0xA0 || 0xBF < c {
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case leadED:
			if c&0xE0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail1
			i++
		case leadF0:
			if c < 0x90 || 0xBF < c {
				v.state = invalid
				return false
			}
			st = tail2
			i++
		case leadF4:
			if c&0xF0 != 0x80 {
				v.state = invalid
				return false
			}
			st = tail2
			i++
		}
	}
	v.state = st
	return true
}

func (v *Validator) Done() bool {
	return v.state == accept
}

func (v *Validator) Reset() {
	v.state = accept
}
