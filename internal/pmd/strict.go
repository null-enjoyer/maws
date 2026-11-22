package pmd

import (
	"encoding/binary"
	"errors"
	"math"
)

// errRescan asks the caller to rerun the scan path for the exact error
var errRescan = errors.New("pmd: rescan")

// aheadMin is the output size below which growth never scans ahead
const aheadMin = 64 << 10

// strictInflater decodes a message in one pass, writing straight into dst.
// It accepts a subset of what the boundary scan plus a compress/flate inflater
// accept. A rejection reports the scan path's error where the decoder can
// prove it, else errRescan, and the caller then names the error from the
// failing block and stream or, failing that, reruns the scan path.
type strictInflater struct {
	deflateBoundary
	out     []byte // dst at full capacity
	w       int
	start   int
	maxOut  int
	ceiling int
	final   bool  // the current block has BFINAL set
	ahead   int   // input offset the last lookahead reached
	reject  error // proven error of a failed run
	// Where the current block and stream start, for naming a rejection
	block     deflateBoundary
	blockW    int
	streamPos int
	streamW   int
	lit       boundaryCodes
	dist      boundaryCodes
	codes     boundaryCodes
}

// decode returns the output or the error the scan path would report, or
// errRescan when only the scan path can name the error. On error it returns
// dst. The caller calls release afterwards.
func (s *strictInflater) decode(dst, src []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	s.deflateBoundary = deflateBoundary{src: src, limit: maxSize}
	s.out, s.w, s.start = dst[:cap(dst)], start, start
	s.maxOut, s.ceiling, s.ahead, s.reject = math.MaxInt, -1, 0, errRescan
	s.streamPos, s.streamW = 0, start
	if maxSize > 0 {
		// Same wrapping as inflateLoop so growth targets match
		s.ceiling = start + maxSize + 1
		if maxSize <= math.MaxInt-start {
			s.maxOut = start + maxSize
		}
	}
	if !s.run() {
		return dst, s.reject
	}
	return s.out[:s.w], nil
}

// release drops the references decode keeps for naming a rejection
func (s *strictInflater) release() {
	s.src, s.out, s.block.src = nil, nil, nil
}

func (s *strictInflater) run() bool {
	for {
		s.block, s.blockW = s.deflateBoundary, s.w
		header := s.take(3)
		if s.err != nil {
			return false
		}
		switch header >> 1 {
		case 0:
			s.align()
			if s.offset() == len(s.src) {
				return true
			}
			n := int(s.take(16))
			nn := s.take(16)
			if s.err != nil || uint16(nn) != ^uint16(n) {
				return false
			}
			start := s.offset()
			if n > len(s.src)-start || !s.room(n) {
				return false
			}
			s.w += copy(s.out[s.w:], s.src[start:start+n])
			s.pos, s.bits, s.nbits = start+n, 0, 0
		case 1:
			s.final = header&1 != 0
			if !s.huffman(&fixedLiteralCodes, &fixedDistanceCodes) {
				return false
			}
		case 2:
			s.final = header&1 != 0
			if !s.dynamic() || !s.huffman(&s.lit, &s.dist) {
				return false
			}
		default:
			return false
		}
		if header&1 != 0 {
			if s.take(s.nbits&7) != 0 || s.err != nil {
				return false
			}
			s.streamPos, s.streamW = s.offset(), s.w
		}
	}
}

// room checks the size limit and grows out for n more stored bytes
func (s *strictInflater) room(n int) bool {
	if n > s.maxOut-s.w {
		s.reject = ErrTooLarge
		return false
	}
	if s.w+n > len(s.out) {
		out := s.grow(s.out, s.w, s.w+n)
		if out == nil {
			return false
		}
		s.out = out
	}
	return true
}

// growCompressed grows out to hold need bytes inside a compressed block, the
// bit state being synced after the current token. When the rest of the input,
// at the ratio so far, would produce twice the output the limit still allows,
// the rest of the stream is scanned once first. A limit or format error found
// there is reported before allocating, and otherwise the growth covers the
// stream. The margin keeps valid messages with uneven ratios from paying
// the scan.
func (s *strictInflater) growCompressed(need int, lit, dist *boundaryCodes) bool {
	off, produced := s.offset(), need-s.start
	if s.limit > 0 && produced > aheadMin && off >= s.ahead &&
		float64(len(s.src)-off)*float64(produced) > 2*float64(s.limit-produced)*float64(max(off, 1)) {
		scan := deflateBoundary{src: s.src, pos: s.pos, bits: s.bits, nbits: s.nbits, decoded: produced, limit: s.limit}
		scan.finish(lit, dist, s.final)
		if scan.err != nil {
			s.reject = scan.err
			return false
		}
		s.ahead = scan.offset()
		need = max(need, s.start+scan.decoded)
	}
	out := s.grow(s.out, s.w, need)
	if out == nil {
		return false
	}
	s.out = out
	return true
}

// grow repeats ensureRoom's doubling until need fits, allocating once. Callers
// check the size limit first, so growth never exceeds what a valid message at
// the limit would allocate
func (s *strictInflater) grow(out []byte, w, need int) []byte {
	c := len(out)
	for c < need {
		t := max(c*2, 512)
		if s.ceiling >= 0 && t > s.ceiling {
			t = s.ceiling
		}
		if t <= c {
			return nil
		}
		c = t
	}
	nb := make([]byte, c)
	copy(nb, out[:w])
	return nb
}

func (s *strictInflater) dynamic() bool {
	nlit := int(s.take(5)) + 257
	ndist := int(s.take(5)) + 1
	ncode := int(s.take(4)) + 4
	if s.err != nil || nlit > 286 || ndist > 30 {
		return false
	}
	var lengths [320]uint8
	for _, i := range boundaryCodeOrder[:ncode] {
		lengths[i] = uint8(s.take(3))
	}
	if s.err != nil || !completeCode(lengths[:19]) || !s.codes.init(lengths[:19]) {
		return false
	}
	for i := 0; i < nlit+ndist; {
		code := s.codes.read(&s.deflateBoundary)
		if s.err != nil {
			return false
		}
		if code < 16 {
			lengths[i] = uint8(code)
			i++
			continue
		}
		var value uint8
		var repeat int
		switch code {
		case 16:
			if i == 0 {
				return false
			}
			value = lengths[i-1]
			repeat = int(s.take(2)) + 3
		case 17:
			repeat = int(s.take(3)) + 3
		case 18:
			repeat = int(s.take(7)) + 11
		}
		if s.err != nil || repeat > nlit+ndist-i {
			return false
		}
		for range repeat {
			lengths[i] = value
			i++
		}
	}
	return completeCode(lengths[:nlit]) && completeCode(lengths[nlit:nlit+ndist]) &&
		s.lit.init(lengths[:nlit]) && s.dist.init(lengths[nlit:nlit+ndist])
}

// completeCode applies compress/flate's rule: a code is empty, complete, or a
// single one-bit code
func completeCode(lengths []uint8) bool {
	var count [16]int
	longest := 0
	for _, n := range lengths {
		count[n]++
		longest = max(longest, int(n))
	}
	if longest == 0 {
		return true
	}
	code := 0
	for n := 1; n <= longest; n++ {
		code = code<<1 + count[n]
	}
	return code == 1<<longest || (code == 1 && longest == 1)
}

// huffman decodes one compressed block. Every token needs at most 48 bits, so
// a refill to 56 bits covers it and only the source tail takes checked reads.
func (s *strictInflater) huffman(lit, dist *boundaryCodes) bool {
	src := s.src
	bits, nbits, pos := s.bits, s.nbits, s.pos
	out, w, base, maxOut := s.out, s.w, s.start, s.maxOut
	for {
		if nbits < 48 {
			if len(src)-pos >= 8 {
				bits |= binary.LittleEndian.Uint64(src[pos:]) << nbits
				pos += int((63 - nbits) >> 3)
				nbits |= 56
			} else {
				for nbits <= 56 && pos < len(src) {
					bits |= uint64(src[pos]) << nbits
					pos++
					nbits += 8
				}
			}
		}
		var sym int
		if e := lit.lookup[bits&511]; e&15 != 0 && uint(e&15) <= nbits {
			bits >>= e & 15
			nbits -= uint(e & 15)
			sym = int(e >> 4)
		} else {
			s.bits, s.nbits, s.pos = bits, nbits, pos
			sym = lit.read(&s.deflateBoundary)
			if s.err != nil {
				return false
			}
			bits, nbits, pos = s.bits, s.nbits, s.pos
		}
		if sym < 256 {
			if w >= maxOut {
				s.reject = ErrTooLarge
				return false
			}
			if w == len(out) {
				s.bits, s.nbits, s.pos, s.w = bits, nbits, pos, w
				if !s.growCompressed(w+1, lit, dist) {
					return false
				}
				out = s.out
			}
			out[w] = byte(sym)
			w++
			continue
		}
		if sym == 256 {
			break
		}
		if sym > 285 {
			return false
		}
		length := lengthBases[sym-257]
		if sym >= 265 && sym < 285 {
			nb := uint(sym-261) / 4
			if nbits < nb {
				return false
			}
			length += int(bits & (1<<nb - 1))
			bits >>= nb
			nbits -= nb
		}
		var dsym int
		if e := dist.lookup[bits&511]; e&15 != 0 && uint(e&15) <= nbits {
			bits >>= e & 15
			nbits -= uint(e & 15)
			dsym = int(e >> 4)
		} else {
			s.bits, s.nbits, s.pos = bits, nbits, pos
			dsym = dist.read(&s.deflateBoundary)
			if s.err != nil {
				return false
			}
			bits, nbits, pos = s.bits, s.nbits, s.pos
		}
		if dsym >= 30 {
			return false
		}
		d := dsym + 1
		if dsym >= 4 {
			nb := uint(dsym)/2 - 1
			if nbits < nb {
				return false
			}
			extra := (dsym&1)<<nb | int(bits&(1<<nb-1))
			bits >>= nb
			nbits -= nb
			d = 1<<(nb+1) + 1 + extra
		}
		// The scan path checks the limit before history
		if length > maxOut-w {
			s.reject = ErrTooLarge
			return false
		}
		if d > w-base {
			return false
		}
		if w+length > len(out) {
			s.bits, s.nbits, s.pos, s.w = bits, nbits, pos, w
			if !s.growCompressed(w+length, lit, dist) {
				return false
			}
			out = s.out
		}
		if d >= length {
			w += copy(out[w:w+length], out[w-d:])
		} else {
			from, end := w-d, w+length
			for w < end {
				w += copy(out[w:end], out[from:w])
			}
		}
	}
	s.bits, s.nbits, s.pos, s.out, s.w = bits, nbits, pos, out, w
	return true
}
