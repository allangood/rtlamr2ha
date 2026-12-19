// Package iqsynth builds synthetic RTL-SDR IQ captures containing meter
// transmissions with chosen field values. It exists because no dongle is
// needed to test the decoders and the pipeline: tests (and tools/iqsynth,
// which writes golden-test inputs) encode packets here, and the real decoder
// has to find them again.
//
// Packets are on-off keyed: a chip is either carrier (amplitude Amplitude, at
// a random phase per packet) or nothing. Manchester protocols (SCM, SCM+,
// IDM, NetIDM) send each bit as two chips, 1 = on-off, 0 = off-on. R900 sends
// its preamble the same way and its data as 4-chip 6-ary digits.
package iqsynth

import (
	"encoding/binary"
	"math"
	"math/rand"

	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/crc"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900"
)

// Amplitude of an "on" chip, in 8-bit sample units.
const Amplitude = 100.0

var (
	bch   = crc.NewCRC("BCH", 0, 0x6F63, 0)
	ccitt = crc.NewCRC("CCITT", 0xFFFF, 0x1021, 0x1D0F)
)

// Capture accumulates IQ samples.
type Capture struct {
	chipLength int
	noise      float64
	rng        *rand.Rand
	iq         []byte
}

// NewCapture returns an empty capture. chipLength is samples per chip
// (rtlamr's -symbollength); the matching sample rate is 32768*chipLength.
// noise is the standard deviation of Gaussian noise added to I and Q, in
// sample units (0 for a clean signal). seed makes noise and phase repeatable.
func NewCapture(chipLength int, seed int64, noise float64) *Capture {
	return &Capture{chipLength: chipLength, noise: noise, rng: rand.New(rand.NewSource(seed))}
}

// SampleRate returns the sample rate this capture represents.
func (c *Capture) SampleRate() int { return 32768 * c.chipLength }

// Silence appends n samples with no signal (noise only).
func (c *Capture) Silence(n int) {
	for i := 0; i < n; i++ {
		c.sample(0, 0)
	}
}

// Chips appends an on-off keyed chip stream (one byte, 0 or 1, per chip).
func (c *Capture) Chips(chips []byte) {
	phase := c.rng.Float64() * 2 * math.Pi
	i, q := Amplitude*math.Cos(phase), Amplitude*math.Sin(phase)
	for _, chip := range chips {
		for n := 0; n < c.chipLength; n++ {
			if chip != 0 {
				c.sample(i, q)
			} else {
				c.sample(0, 0)
			}
		}
	}
}

// Bytes returns the capture.
func (c *Capture) Bytes() []byte { return c.iq }

func (c *Capture) sample(i, q float64) {
	if c.noise > 0 {
		i += c.rng.NormFloat64() * c.noise
		q += c.rng.NormFloat64() * c.noise
	}
	c.iq = append(c.iq, quantize(i), quantize(q))
}

func quantize(v float64) byte {
	v = math.Round(127.5 + v)
	return byte(math.Max(0, math.Min(255, v)))
}

// manchester expands bits (MSB first, as bytes) into chips, using only the
// first nbits bits.
func manchester(data []byte, nbits int) []byte {
	chips := make([]byte, 0, 2*nbits)
	for i := 0; i < nbits; i++ {
		if data[i>>3]>>(7-uint(i&7))&1 == 1 {
			chips = append(chips, 1, 0)
		} else {
			chips = append(chips, 0, 1)
		}
	}
	return chips
}

// bitWriter sets bit fields MSB first in a byte slice.
type bitWriter []byte

func (b bitWriter) put(pos, width int, v uint64) {
	for i := 0; i < width; i++ {
		bit := v >> uint(width-1-i) & 1
		idx := pos + i
		if bit == 1 {
			b[idx>>3] |= 0x80 >> uint(idx&7)
		} else {
			b[idx>>3] &^= 0x80 >> uint(idx&7)
		}
	}
}

// SCM is a Standard Consumption Message (96 bits, BCH checksum).
type SCM struct {
	ID          uint32 // 26 bits
	Type        uint8  // 4 bits
	TamperPhy   uint8  // 2 bits
	TamperEnc   uint8  // 2 bits
	Consumption uint32 // 24 bits
}

// Chips returns the SCM packet, preamble included, as chips.
func (m SCM) Chips() []byte {
	b := bitWriter(make([]byte, 12))
	b.put(0, 21, 0b111110010101001100000) // preamble
	b.put(21, 2, uint64(m.ID>>24))
	b.put(24, 2, uint64(m.TamperPhy))
	b.put(26, 4, uint64(m.Type))
	b.put(30, 2, uint64(m.TamperEnc))
	b.put(32, 24, uint64(m.Consumption))
	b.put(56, 24, uint64(m.ID))
	// BCH with zero residue: the checksum of the data makes the whole zero.
	b.put(80, 16, uint64(bch.Checksum(b[2:10])))
	return manchester(b, 96)
}

// SCMPlus is an SCM+ message (16 bytes, CCITT checksum).
type SCMPlus struct {
	EndpointType uint8
	EndpointID   uint32
	Consumption  uint32
	Tamper       uint16
}

// Chips returns the SCM+ packet, preamble included, as chips.
func (m SCMPlus) Chips() []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint16(b[0:], 0x16A3) // frame sync (preamble)
	b[2] = 0x1E                               // protocol ID
	b[3] = m.EndpointType
	binary.BigEndian.PutUint32(b[4:], m.EndpointID)
	binary.BigEndian.PutUint32(b[8:], m.Consumption)
	binary.BigEndian.PutUint16(b[12:], m.Tamper)
	binary.BigEndian.PutUint16(b[14:], ^ccitt.Checksum(b[2:14]))
	return manchester(b, 128)
}

// IDM is an Interval Data Message (92 bytes, two CCITT checksums). Fields not
// listed are sent as zero.
type IDM struct {
	ERTType              uint8 // 4 bits
	ERTSerialNumber      uint32
	LastConsumptionCount uint32
}

// Chips returns the IDM packet, preamble included, as chips.
func (m IDM) Chips() []byte {
	b := idmFrame(0x1C, m.ERTType, m.ERTSerialNumber)
	binary.BigEndian.PutUint32(b[29:], m.LastConsumptionCount)
	return sealIDM(b)
}

// NetIDM is a Net Interval Data Message (same frame as IDM).
type NetIDM struct {
	ERTType            uint8 // 4 bits
	ERTSerialNumber    uint32
	LastConsumption    uint32 // 24 bits
	LastGeneration     uint32 // 24 bits
	LastConsumptionNet uint32
}

// Chips returns the NetIDM packet, preamble included, as chips.
func (m NetIDM) Chips() []byte {
	b := idmFrame(0x1C, m.ERTType, m.ERTSerialNumber)
	put24(b[25:], m.LastConsumption)
	put24(b[28:], m.LastGeneration)
	binary.BigEndian.PutUint32(b[34:], m.LastConsumptionNet)
	return sealIDM(b)
}

func idmFrame(packetType, ertType uint8, serial uint32) []byte {
	b := make([]byte, 92)
	binary.BigEndian.PutUint32(b[0:], 0x555516A3) // preamble
	b[4] = packetType
	b[5] = 0x5C // packet length
	b[8] = ertType & 0x0F
	binary.BigEndian.PutUint32(b[9:], serial)
	return b
}

func sealIDM(b []byte) []byte {
	binary.BigEndian.PutUint16(b[88:], ^ccitt.Checksum(b[9:13]))
	binary.BigEndian.PutUint16(b[90:], ^ccitt.Checksum(b[4:90]))
	return manchester(b, 92*8)
}

func put24(b []byte, v uint32) {
	b[0], b[1], b[2] = byte(v>>16), byte(v>>8), byte(v)
}

// R900Chips returns an R900 packet as chips. The checksum is computed from
// the fields; any checksum already in m is ignored.
func R900Chips(m r900.R900) []byte {
	var chips []byte
	for _, bit := range "00000000000000001110010101100100" { // preamble
		if bit == '1' {
			chips = append(chips, 1, 0)
		} else {
			chips = append(chips, 0, 1)
		}
	}
	// SymMap gives two 4-chip digit patterns per byte, high nibble first.
	for _, sym := range m.WithChecksum().SymMap() {
		for _, nibble := range []byte{sym >> 4, sym & 0x0F} {
			chips = append(chips, nibble>>3&1, nibble>>2&1, nibble>>1&1, nibble&1)
		}
	}
	return chips
}
