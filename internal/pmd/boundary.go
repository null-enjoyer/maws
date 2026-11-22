package pmd

import (
	"compress/flate"
	"encoding/binary"
	"io"
	"math/bits"
)

// deflateBoundary scans block structure without copying literals or matches.
// The restored tail must supply an empty stored block's length, never data.
type deflateBoundary struct {
	src     []byte
	pos     int
	bits    uint64
	nbits   uint
	err     error
	decoded int
	limit   int
}

// fill prefetches wire bytes while offset discounts unread whole bytes
func (s *deflateBoundary) fill(n uint) {
	if s.nbits < n && len(s.src)-s.pos >= 4 {
		s.bits |= uint64(binary.LittleEndian.Uint32(s.src[s.pos:])) << s.nbits
		s.pos += 4
		s.nbits += 32
	}
	for s.nbits < n && s.pos < len(s.src) {
		s.bits |= uint64(s.src[s.pos]) << s.nbits
		s.pos++
		s.nbits += 8
	}
}

func (s *deflateBoundary) take(n uint) uint32 {
	if s.nbits < n {
		s.fill(n)
		if s.nbits < n {
			s.err = io.ErrUnexpectedEOF
			return 0
		}
	}
	v := uint32(s.bits & (1<<n - 1))
	s.bits >>= n
	s.nbits -= n
	return v
}

func (s *deflateBoundary) align() {
	s.take(s.nbits & 7)
}

func (s *deflateBoundary) offset() int {
	return s.pos - int(s.nbits/8)
}

func (s *deflateBoundary) output(n int) {
	if s.limit > 0 {
		if n > s.limit-s.decoded {
			s.err = ErrTooLarge
			return
		}
		s.decoded += n
	}
}

// stream ends at BFINAL or the stripped empty block. done identifies the
// message boundary, including an empty stored block whose BFINAL is set.
func (s *deflateBoundary) stream() (end int, done bool, err error) {
	for s.err == nil {
		header := s.take(3)
		if s.err != nil {
			break
		}
		switch header >> 1 {
		case 0:
			s.align()
			if s.offset() == len(s.src) {
				return len(s.src), true, nil
			}
			n := int(s.take(16))
			nn := s.take(16)
			if s.err != nil {
				break
			}
			if uint16(nn) != ^uint16(n) {
				s.err = flate.CorruptInputError(s.offset())
				break
			}
			s.output(n)
			start := s.offset()
			if n > len(s.src)-start {
				s.err = io.ErrUnexpectedEOF
				break
			}
			s.pos, s.bits, s.nbits = start+n, 0, 0
		case 1:
			s.compressed(&fixedLiteralCodes, &fixedDistanceCodes)
		case 2:
			var literal, distance boundaryCodes
			s.dynamic(&literal, &distance)
			if s.err == nil {
				s.compressed(&literal, &distance)
			}
		default:
			s.err = flate.CorruptInputError(s.offset())
		}
		if header&1 != 0 && s.err == nil {
			if s.take(s.nbits&7) != 0 {
				s.err = flate.CorruptInputError(s.offset())
				break
			}
			return s.offset(), false, nil
		}
	}
	return 0, false, s.err
}

// finish scans the rest of a compressed block and of its stream
func (s *deflateBoundary) finish(literal, distance *boundaryCodes, final bool) {
	s.compressed(literal, distance)
	if s.err != nil {
		return
	}
	if !final {
		_, _, s.err = s.stream()
		return
	}
	if s.take(s.nbits&7) != 0 {
		s.err = flate.CorruptInputError(s.offset())
	}
}

var lengthBases = [...]int{3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258}

func (s *deflateBoundary) compressed(literal, distance *boundaryCodes) {
	for s.err == nil {
		symbol := literal.readBuffered(s)
		if symbol < 0 {
			symbol = literal.read(s)
		}
		switch {
		case symbol < 256:
			s.output(1)
		case symbol == 256:
			return
		case symbol > 285:
			s.err = flate.CorruptInputError(s.offset())
		default:
			length := lengthBases[symbol-257]
			if symbol >= 265 && symbol < 285 {
				length += int(s.take(uint((symbol - 261) / 4)))
			}
			s.output(length)
			dist := distance.readBuffered(s)
			if dist < 0 {
				dist = distance.read(s)
			}
			if dist >= 30 {
				s.err = flate.CorruptInputError(s.offset())
			} else if dist >= 4 {
				s.take(uint(dist/2 - 1))
			}
		}
	}
}

var boundaryCodeOrder = [...]int{16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15}

func (s *deflateBoundary) dynamic(literal, distance *boundaryCodes) {
	nlit := int(s.take(5)) + 257
	ndist := int(s.take(5)) + 1
	ncode := int(s.take(4)) + 4
	var lengths [320]uint8
	for _, i := range boundaryCodeOrder[:ncode] {
		lengths[i] = uint8(s.take(3))
	}
	var codes boundaryCodes
	if nlit > 286 || !codes.init(lengths[:19]) {
		s.err = flate.CorruptInputError(s.offset())
		return
	}
	for i := 0; i < nlit+ndist && s.err == nil; {
		code := codes.read(s)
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
				s.err = flate.CorruptInputError(s.offset())
				return
			}
			value = lengths[i-1]
			repeat = int(s.take(2)) + 3
		case 17:
			repeat = int(s.take(3)) + 3
		case 18:
			repeat = int(s.take(7)) + 11
		}
		if repeat > nlit+ndist-i {
			s.err = flate.CorruptInputError(s.offset())
			return
		}
		for range repeat {
			lengths[i] = value
			i++
		}
	}
	if !literal.init(lengths[:nlit]) || !distance.init(lengths[nlit:nlit+ndist]) {
		s.err = flate.CorruptInputError(s.offset())
	}
}

// boundaryCodes stores canonical codes and a nine-bit lookup for short codes
type boundaryCodes struct {
	counts  [16]int
	symbols [288]uint16
	lookup  [512]uint16
}

func (h *boundaryCodes) init(lengths []uint8) bool {
	*h = boundaryCodes{}
	for _, n := range lengths {
		h.counts[n]++
	}
	h.counts[0] = 0
	var next [16]int
	var offsets [16]int
	code, count := 0, 0
	for n := 1; n < 16; n++ {
		code = (code + h.counts[n-1]) << 1
		if code+h.counts[n] > 1<<n {
			return false
		}
		next[n], offsets[n] = code, count
		count += h.counts[n]
	}
	for symbol, n := range lengths {
		if n == 0 {
			continue
		}
		h.symbols[offsets[n]] = uint16(symbol)
		offsets[n]++
		if n <= 9 {
			reversed := int(bits.Reverse16(uint16(next[n]))) >> (16 - n)
			for i := reversed; i < len(h.lookup); i += 1 << n {
				h.lookup[i] = uint16(symbol<<4) | uint16(n)
			}
		}
		next[n]++
	}
	return true
}

// readBuffered decodes a short code from prefetched bits, or returns -1
func (h *boundaryCodes) readBuffered(s *deflateBoundary) int {
	if s.nbits < 9 {
		return -1
	}
	entry := h.lookup[s.bits&511]
	n := uint(entry & 15)
	if n == 0 {
		return -1
	}
	s.bits >>= n
	s.nbits -= n
	return int(entry >> 4)
}

func (h *boundaryCodes) read(s *deflateBoundary) int {
	if s.nbits < 9 {
		s.fill(9)
	}
	entry := h.lookup[s.bits&511]
	if n := uint(entry & 15); n != 0 && n <= s.nbits {
		s.bits >>= n
		s.nbits -= n
		return int(entry >> 4)
	}
	code, first, index := 0, 0, 0
	for n := 1; n < 16 && s.err == nil; n++ {
		code |= int(s.take(1))
		count := h.counts[n]
		if code >= first && code-first < count {
			return int(h.symbols[index+code-first])
		}
		index += count
		first = (first + count) << 1
		code <<= 1
	}
	if s.err == nil {
		s.err = flate.CorruptInputError(s.offset())
	}
	return 0
}

var fixedLiteralCodes, fixedDistanceCodes = func() (boundaryCodes, boundaryCodes) {
	var lengths [288]uint8
	for i := range lengths {
		switch {
		case i < 144:
			lengths[i] = 8
		case i < 256:
			lengths[i] = 9
		case i < 280:
			lengths[i] = 7
		default:
			lengths[i] = 8
		}
	}
	var literal, distance boundaryCodes
	literal.init(lengths[:])
	for i := range 32 {
		lengths[i] = 5
	}
	distance.init(lengths[:32])
	return literal, distance
}()
