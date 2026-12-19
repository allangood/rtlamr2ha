// Package rtltcp implements the rtl_tcp wire protocol: a client Source for
// remote rtl_tcp servers, plus the shared protocol definitions used by the
// test server in rtltcptest.
//
// Protocol (from rtl_tcp.c): on connect the server sends a 12-byte header
// ("RTL0", tuner type, gain count; big endian), then streams raw IQ bytes.
// The client sends 5-byte commands: 1 byte command, 4 byte big-endian
// parameter.
package rtltcp

import (
	"encoding/binary"
	"fmt"
	"io"
)

// Magic starts every rtl_tcp header.
var Magic = [4]byte{'R', 'T', 'L', '0'}

// Command identifiers, as defined in rtl_tcp.c.
const (
	CmdCenterFreq     uint8 = 0x01
	CmdSampleRate     uint8 = 0x02
	CmdTunerGainMode  uint8 = 0x03 // 0 = automatic, 1 = manual
	CmdTunerGain      uint8 = 0x04 // tenths of a dB
	CmdFreqCorrection uint8 = 0x05 // ppm, int32
	CmdTunerIfGain    uint8 = 0x06
	CmdTestMode       uint8 = 0x07
	CmdAGCMode        uint8 = 0x08
	CmdDirectSampling uint8 = 0x09
	CmdOffsetTuning   uint8 = 0x0A
	CmdRTLXtalFreq    uint8 = 0x0B
	CmdTunerXtalFreq  uint8 = 0x0C
	CmdGainByIndex    uint8 = 0x0D
	CmdBiasTee        uint8 = 0x0E
)

// Header is the dongle information the server sends on connect.
type Header struct {
	Magic     [4]byte
	Tuner     uint32
	GainCount uint32
}

// HeaderSize is the encoded size of Header.
const HeaderSize = 12

// Encode returns the wire form of h.
func (h Header) Encode() []byte {
	b := make([]byte, HeaderSize)
	copy(b, h.Magic[:])
	binary.BigEndian.PutUint32(b[4:], h.Tuner)
	binary.BigEndian.PutUint32(b[8:], h.GainCount)
	return b
}

// ReadHeader reads and validates a header.
func ReadHeader(r io.Reader) (Header, error) {
	var b [HeaderSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return Header{}, fmt.Errorf("read rtl_tcp header: %w", err)
	}
	var h Header
	copy(h.Magic[:], b[:4])
	h.Tuner = binary.BigEndian.Uint32(b[4:])
	h.GainCount = binary.BigEndian.Uint32(b[8:])
	if h.Magic != Magic {
		return h, fmt.Errorf("not an rtl_tcp server: header magic %q", h.Magic[:])
	}
	return h, nil
}

// Command is one client-to-server command.
type Command struct {
	ID    uint8
	Param uint32
}

// CommandSize is the encoded size of Command.
const CommandSize = 5

// Encode returns the wire form of c.
func (c Command) Encode() []byte {
	b := make([]byte, CommandSize)
	b[0] = c.ID
	binary.BigEndian.PutUint32(b[1:], c.Param)
	return b
}

// DecodeCommand parses the wire form of a command.
func DecodeCommand(b [CommandSize]byte) Command {
	return Command{ID: b[0], Param: binary.BigEndian.Uint32(b[1:])}
}
