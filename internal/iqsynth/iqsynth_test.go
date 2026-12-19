package iqsynth_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/idm"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/netidm"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/protocol"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900bcd"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/scm"
	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/scmplus"
	"github.com/allangood/rtlamr2ha/internal/iqsynth"
	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// decodeAll runs the upstream decoder over iq and returns each distinct message.
func decodeAll(t *testing.T, protocolName string, chipLength int, iq []byte) []protocol.Message {
	t.Helper()
	p, err := protocol.NewParser(protocolName, chipLength)
	if err != nil {
		t.Fatal(err)
	}
	d := protocol.NewDecoder()
	d.RegisterProtocol(p)
	d.Allocate()

	// Pad so packets near the end are fully inside the decoder's window.
	iq = append(iq, make([]byte, 4*d.Cfg.BufferLength)...)
	for i := len(iq) - 4*d.Cfg.BufferLength; i < len(iq); i++ {
		iq[i] = sdr.Silence
	}

	seen := map[protocol.Digest]bool{}
	var msgs []protocol.Message
	block := d.Cfg.BlockSize2
	for off := 0; off+block <= len(iq); off += block {
		for msg := range d.Decode(iq[off : off+block]) {
			if dg := protocol.NewDigest(msg); !seen[dg] {
				seen[dg] = true
				msgs = append(msgs, msg)
			}
		}
	}
	return msgs
}

func capture(chipLength int, packets ...[]byte) []byte {
	c := iqsynth.NewCapture(chipLength, 1, 4)
	for _, p := range packets {
		c.Silence(20000)
		c.Chips(p)
	}
	c.Silence(20000)
	return c.Bytes()
}

var chipLengths = []int{8, 32, 72}

func TestSCMRoundTrip(t *testing.T) {
	want := iqsynth.SCM{ID: 0x2ABCDEF & (1<<26 - 1), Type: 7, TamperPhy: 2, TamperEnc: 1, Consumption: 123456}
	for _, cl := range chipLengths {
		t.Run(fmt.Sprint(cl), func(t *testing.T) {
			msgs := decodeAll(t, "scm", cl, capture(cl, want.Chips()))
			if len(msgs) != 1 {
				t.Fatalf("decoded %d messages, want 1", len(msgs))
			}
			got := msgs[0].(scm.SCM)
			if got.ID != want.ID || got.Type != want.Type || got.Consumption != want.Consumption ||
				got.TamperPhy != want.TamperPhy || got.TamperEnc != want.TamperEnc {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestSCMPlusRoundTrip(t *testing.T) {
	want := iqsynth.SCMPlus{EndpointType: 0xBC, EndpointID: 70123456, Consumption: 987654, Tamper: 0x0102}
	for _, cl := range chipLengths {
		t.Run(fmt.Sprint(cl), func(t *testing.T) {
			msgs := decodeAll(t, "scm+", cl, capture(cl, want.Chips()))
			if len(msgs) != 1 {
				t.Fatalf("decoded %d messages, want 1", len(msgs))
			}
			got := msgs[0].(scmplus.SCM)
			if got.EndpointID != want.EndpointID || got.EndpointType != want.EndpointType ||
				got.Consumption != want.Consumption || got.Tamper != want.Tamper ||
				got.ProtocolID != 0x1E {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestIDMRoundTrip(t *testing.T) {
	want := iqsynth.IDM{ERTType: 7, ERTSerialNumber: 33333333, LastConsumptionCount: 4242424}
	for _, cl := range chipLengths {
		t.Run(fmt.Sprint(cl), func(t *testing.T) {
			msgs := decodeAll(t, "idm", cl, capture(cl, want.Chips()))
			if len(msgs) != 1 {
				t.Fatalf("decoded %d messages, want 1", len(msgs))
			}
			got := msgs[0].(idm.IDM)
			if got.ERTSerialNumber != want.ERTSerialNumber || got.ERTType != want.ERTType ||
				got.LastConsumptionCount != want.LastConsumptionCount {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestNetIDMRoundTrip(t *testing.T) {
	want := iqsynth.NetIDM{ERTType: 8, ERTSerialNumber: 44444444, LastConsumption: 0xABCDEF, LastGeneration: 0x123456, LastConsumptionNet: 99999}
	for _, cl := range chipLengths {
		t.Run(fmt.Sprint(cl), func(t *testing.T) {
			msgs := decodeAll(t, "netidm", cl, capture(cl, want.Chips()))
			if len(msgs) != 1 {
				t.Fatalf("decoded %d messages, want 1", len(msgs))
			}
			got := msgs[0].(netidm.NetIDM)
			if got.ERTSerialNumber != want.ERTSerialNumber || got.ERTType != want.ERTType ||
				got.LastConsumption != want.LastConsumption || got.LastGeneration != want.LastGeneration ||
				got.LastConsumptionNet != want.LastConsumptionNet {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestR900RoundTrip(t *testing.T) {
	want := r900.R900{ID: 1550123456, Unkn1: 0xA5, NoUse: 3, BackFlow: 1, Consumption: 0x123456, Unkn3: 2, Leak: 9, LeakNow: 1}
	for _, cl := range chipLengths {
		t.Run(fmt.Sprint(cl), func(t *testing.T) {
			msgs := decodeAll(t, "r900", cl, capture(cl, iqsynth.R900Chips(want)))
			if len(msgs) != 1 {
				t.Fatalf("decoded %d messages, want 1", len(msgs))
			}
			got := msgs[0].(r900.R900)
			if !reflect.DeepEqual(got, want.WithChecksum()) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestR900BCDRoundTrip(t *testing.T) {
	// BCD: the hex digits of the transmitted value are the decimal reading.
	sent := r900.R900{ID: 1550123456, Consumption: 0x123456}
	msgs := decodeAll(t, "r900bcd", 32, capture(32, iqsynth.R900Chips(sent)))
	if len(msgs) != 1 {
		t.Fatalf("decoded %d messages, want 1", len(msgs))
	}
	if got := msgs[0].(r900bcd.R900BCD).Consumption; got != 123456 {
		t.Fatalf("consumption = %d, want 123456", got)
	}
}

func TestSeveralPacketsInOneCapture(t *testing.T) {
	a := iqsynth.SCM{ID: 111, Type: 7, Consumption: 1}
	b := iqsynth.SCM{ID: 222, Type: 8, Consumption: 2}
	msgs := decodeAll(t, "scm", 72, capture(72, a.Chips(), b.Chips()))
	if len(msgs) != 2 {
		t.Fatalf("decoded %d messages, want 2", len(msgs))
	}
	if msgs[0].MeterID() != 111 || msgs[1].MeterID() != 222 {
		t.Fatalf("meter IDs = %d, %d", msgs[0].MeterID(), msgs[1].MeterID())
	}
}
