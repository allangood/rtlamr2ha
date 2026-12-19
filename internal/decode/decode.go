// Package decode turns IQ sample blocks into meter messages, using the
// rtlamr decoders vendored in ./rtlamr. It adds what upstream keeps in its
// main package: protocol selection, tuning, and suppression of messages seen
// twice because they straddle two sample blocks.
package decode

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/idm"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/netidm"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/protocol"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900bcd"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/scm"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/scmplus"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// Message is a decoded upstream rtlamr message.
type Message struct {
	protocol.Message
}

// Decoder decodes sample blocks. It is not safe for concurrent use.
type Decoder struct {
	protocols  []string
	chipLength int

	// dec is a pointer: parsers keep a pointer to the decoder they were
	// registered with (R900 reads its buffers), so it must never be copied.
	dec    *protocol.Decoder
	tuning sdr.Tuning

	// Digests of messages from the previous and current block. A packet that
	// starts near a block boundary is found in two consecutive blocks.
	prev, next map[protocol.Digest]bool
}

// New returns a decoder for the given protocols (meter.Protocols names).
// chipLength is samples per chip, rtlamr's -symbollength; the sample rate is
// 32768 * chipLength.
func New(protocols []string, chipLength int) (*Decoder, error) {
	if len(protocols) == 0 {
		return nil, errors.New("no protocols to decode")
	}
	if chipLength <= 0 {
		return nil, fmt.Errorf("invalid chip length %d", chipLength)
	}
	for _, p := range protocols {
		if !slices.Contains(meter.Protocols, p) {
			return nil, fmt.Errorf("unknown protocol %q (supported: %v)", p, meter.Protocols)
		}
	}

	dec := new(protocol.Decoder)
	*dec = protocol.NewDecoder()
	var minFreq, maxFreq uint32
	// Register in canonical order so the configuration is deterministic
	// (upstream iterates a map here).
	for _, name := range meter.Protocols {
		if !slices.Contains(protocols, name) {
			continue
		}
		p, err := protocol.NewParser(name, chipLength)
		if err != nil {
			return nil, err
		}
		dec.RegisterProtocol(p)

		f := p.Cfg().CenterFreq
		if minFreq == 0 || f < minFreq {
			minFreq = f
		}
		maxFreq = max(maxFreq, f)
	}
	dec.Allocate()

	return &Decoder{
		protocols:  slices.Clone(protocols),
		chipLength: chipLength,
		dec:        dec,
		tuning: sdr.Tuning{
			// Upstream uses the last registered protocol's frequency. With
			// R900 (912.38 MHz) and the ERT protocols (912.60 MHz) enabled
			// together, centering between them is deterministic and keeps both
			// well inside the band.
			CenterFreq: uint32((uint64(minFreq) + uint64(maxFreq)) / 2),
			SampleRate: uint32(dec.Cfg.SampleRate),
			AutoGain:   true,
		},
		prev: map[protocol.Digest]bool{},
		next: map[protocol.Digest]bool{},
	}, nil
}

// Tuning returns the receiver settings this decoder needs.
func (d *Decoder) Tuning() sdr.Tuning { return d.tuning }

// BlockSize returns the number of IQ bytes Decode expects per call.
func (d *Decoder) BlockSize() int { return d.dec.Cfg.BlockSize2 }

// FlushBytes returns how many bytes of silence must follow the last packet of
// a finite stream for it to be reported. A packet is only reported once the
// longest enabled packet length has passed its preamble, plus one block.
func (d *Decoder) FlushBytes() int {
	n := 2 * d.dec.Cfg.BufferLength // samples to bytes
	bs := d.BlockSize()
	return (n + bs - 1) / bs * bs
}

// Reset forgets all stream state (buffered samples and recently reported
// messages). Call it when the stream restarts, e.g. the receiver reopened,
// so samples from before are not spliced onto new ones.
//
// The decoder is rebuilt: some parsers (R900) keep their own sample history,
// unreachable from here, and splicing it onto zeroed buffers decodes
// garbage (an all-zero R900 frame is a valid codeword).
func (d *Decoder) Reset() {
	fresh, err := New(d.protocols, d.chipLength)
	if err != nil {
		panic(fmt.Sprintf("decode: rebuilding a valid decoder failed: %v", err)) // cannot happen
	}
	*d = *fresh
}

// Decode processes the next block of the stream and returns the messages
// completed in it. Blocks must be consecutive and exactly BlockSize bytes.
func (d *Decoder) Decode(block []byte) []Message {
	if len(block) != d.BlockSize() {
		panic(fmt.Sprintf("decode: block of %d bytes, want %d", len(block), d.BlockSize()))
	}

	clear(d.next)
	var out []Message
	for msg := range d.dec.Decode(block) {
		digest := protocol.NewDigest(msg)
		d.next[digest] = true
		if d.prev[digest] {
			continue
		}
		out = append(out, Message{msg})
	}
	d.prev, d.next = d.next, d.prev
	return out
}

// ErrNoMeterID is returned by ToReading for messages with meter ID 0.
var ErrNoMeterID = errors.New("message has meter ID 0")

// ToReading converts a message to a protocol-independent reading.
func ToReading(m Message, at time.Time) (meter.Reading, error) {
	var (
		proto       string
		id          uint32
		consumption uint64
		idKey       string
		consKey     string
	)
	switch msg := m.Message.(type) {
	case scm.SCM:
		proto, id, consumption, idKey, consKey = meter.SCM, msg.ID, uint64(msg.Consumption), "ID", "Consumption"
	case scmplus.SCM:
		proto, id, consumption, idKey, consKey = meter.SCMPlus, msg.EndpointID, uint64(msg.Consumption), "EndpointID", "Consumption"
	case idm.IDM:
		proto, id, consumption, idKey, consKey = meter.IDM, msg.ERTSerialNumber, uint64(msg.LastConsumptionCount), "ERTSerialNumber", "LastConsumptionCount"
	case netidm.NetIDM:
		proto, id, consumption, idKey, consKey = meter.NetIDM, msg.ERTSerialNumber, uint64(msg.LastConsumption), "ERTSerialNumber", "LastConsumption"
	case r900.R900:
		proto, id, consumption, idKey, consKey = meter.R900, msg.ID, uint64(msg.Consumption), "ID", "Consumption"
	case r900bcd.R900BCD:
		proto, id, consumption, idKey, consKey = meter.R900BCD, msg.ID, uint64(msg.Consumption), "ID", "Consumption"
	default:
		return meter.Reading{}, fmt.Errorf("unsupported message type %T", m.Message)
	}

	if id == 0 {
		// No real meter uses ID 0 (and config rejects it). Upstream's SCM
		// parser drops it; R900's does not, and an all-zero R900 frame is a
		// valid codeword, so noise can produce one.
		return meter.Reading{}, ErrNoMeterID
	}

	attrs, err := attributes(m.Message)
	if err != nil {
		return meter.Reading{}, err
	}
	delete(attrs, idKey)
	delete(attrs, consKey)

	return meter.Reading{
		MeterID:     strconv.FormatUint(uint64(id), 10),
		Protocol:    proto,
		MsgType:     m.MsgType(),
		Consumption: consumption,
		Time:        at,
		Checksum:    bytes.Clone(m.Checksum()),
		Attributes:  attrs,
	}, nil
}

// attributes returns the message's fields as rtlamr encodes them in JSON
// (byte slices as base64, numbers kept exact).
func attributes(msg protocol.Message) (map[string]any, error) {
	b, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode %s message: %w", msg.MsgType(), err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var attrs map[string]any
	if err := dec.Decode(&attrs); err != nil {
		return nil, fmt.Errorf("decode %s message: %w", msg.MsgType(), err)
	}
	return attrs, nil
}
