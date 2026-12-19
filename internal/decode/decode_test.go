package decode

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900"
	"github.com/allangood/rtlamr2ha/internal/iqsynth"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
	"github.com/allangood/rtlamr2ha/internal/testfiles"
)

// decodeFile runs the decoder over a capture, padded so trailing packets are
// seen, and returns every message.
func decodeFile(t *testing.T, d *Decoder, iq []byte) []Message {
	t.Helper()
	pad := d.FlushBytes()
	for i := 0; i < pad; i++ {
		iq = append(iq, sdr.Silence)
	}
	var msgs []Message
	bs := d.BlockSize()
	for off := 0; off+bs <= len(iq); off += bs {
		msgs = append(msgs, d.Decode(iq[off:off+bs])...)
	}
	return msgs
}

// rtlamrJSON renders messages the way rtlamr -format json does, minus
// Time/Offset/Length, sorted (parser output order is not deterministic).
func rtlamrJSON(t *testing.T, msgs []Message) []string {
	t.Helper()
	var lines []string
	for _, m := range msgs {
		b, err := json.Marshal(struct {
			Type    string
			Message any
		}{m.MsgType(), m.Message})
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(b))
	}
	slices.Sort(lines)
	return lines
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []string
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 1<<20), 1<<20)
	for s.Scan() {
		lines = append(lines, s.Text())
	}
	slices.Sort(lines)
	return lines
}

// TestGoldenParityWithUpstreamRtlamr: our decoder must produce exactly the
// messages the upstream rtlamr v0.9.7 binary produced from the same capture
// (references made by scripts/golden-reference).
func TestGoldenParityWithUpstreamRtlamr(t *testing.T) {
	cases := []struct {
		name       string
		chipLength int
	}{
		{"synth_mixed_cl72", 72},
		{"synth_mixed_cl32", 32},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			iq, err := os.ReadFile(testfiles.Path(t, c.name+".bin"))
			if err != nil {
				t.Fatal(err)
			}
			d, err := New(meter.Protocols, c.chipLength)
			if err != nil {
				t.Fatal(err)
			}
			got := rtlamrJSON(t, decodeFile(t, d, iq))
			want := readLines(t, testfiles.Path(t, c.name+".rtlamr-v0.9.7.jsonl"))
			if len(want) == 0 {
				t.Fatal("empty reference")
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("decoded messages differ from rtlamr v0.9.7\n got: %d\n%s\nwant: %d\n%s",
					len(got), joinLines(got), len(want), joinLines(want))
			}
		})
	}
}

// The real capture shipped with upstream rtlamr (assets/sample.bin), recorded
// at 78 samples per chip. The rtlamr binary refuses that chip length, so the
// expected values come from the upstream decoder library.
func TestUpstreamSampleCapture(t *testing.T) {
	iq, err := os.ReadFile(testfiles.Path(t, "scm_cl78_upstream_sample.bin"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := New([]string{meter.SCM}, 78)
	if err != nil {
		t.Fatal(err)
	}
	got := rtlamrJSON(t, decodeFile(t, d, iq))
	want := []string{`{"Type":"SCM","Message":{"ID":17569243,"Type":8,"TamperPhy":1,"TamperEnc":3,"Consumption":101714,"ChecksumVal":22521}}`}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func TestMessagesSpanningBlocksAreReportedOnce(t *testing.T) {
	// Packets at every offset within a block: each must be reported exactly
	// once, whichever two blocks it straddles.
	d, err := New([]string{meter.SCM}, 32)
	if err != nil {
		t.Fatal(err)
	}
	pkt := iqsynth.SCM{ID: 1234, Type: 7, Consumption: 99}.Chips()
	for _, lead := range []int{0, 1, d.BlockSize() / 4, d.BlockSize()/2 - 1} {
		c := iqsynth.NewCapture(32, 1, 0)
		c.Silence(lead)
		c.Chips(pkt)
		d, _ := New([]string{meter.SCM}, 32)
		if n := len(decodeFile(t, d, c.Bytes())); n != 1 {
			t.Errorf("lead %d samples: %d messages, want 1", lead, n)
		}
	}
}

func TestTuning(t *testing.T) {
	cases := []struct {
		protocols  []string
		chipLength int
		want       sdr.Tuning
	}{
		{[]string{meter.SCM}, 72, sdr.Tuning{CenterFreq: 912600155, SampleRate: 2359296, AutoGain: true}},
		{[]string{meter.R900}, 32, sdr.Tuning{CenterFreq: 912380000, SampleRate: 1048576, AutoGain: true}},
		// Mixed bands: center between them, deterministically.
		{[]string{meter.R900, meter.SCM}, 72, sdr.Tuning{CenterFreq: 912490077, SampleRate: 2359296, AutoGain: true}},
		{[]string{meter.SCM, meter.R900}, 72, sdr.Tuning{CenterFreq: 912490077, SampleRate: 2359296, AutoGain: true}},
	}
	for _, c := range cases {
		d, err := New(c.protocols, c.chipLength)
		if err != nil {
			t.Fatal(err)
		}
		if got := d.Tuning(); got != c.want {
			t.Errorf("%v@%d: tuning %+v, want %+v", c.protocols, c.chipLength, got, c.want)
		}
	}
}

func TestNewRejectsBadInput(t *testing.T) {
	if _, err := New([]string{"bogus"}, 72); err == nil {
		t.Error("unknown protocol accepted")
	}
	if _, err := New(nil, 72); err == nil {
		t.Error("no protocols accepted")
	}
	if _, err := New([]string{meter.SCM}, 0); err == nil {
		t.Error("chip length 0 accepted")
	}
}

func TestToReading(t *testing.T) {
	iq, err := os.ReadFile(testfiles.Path(t, "synth_mixed_cl32.bin"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(meter.Protocols, 32)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	type key struct{ protocol, id string }
	got := map[key]meter.Reading{}
	for _, m := range decodeFile(t, d, iq) {
		r, err := ToReading(m, now)
		if err != nil {
			t.Fatal(err)
		}
		got[key{r.Protocol, r.MeterID}] = r
	}

	cases := []struct {
		protocol, id, msgType string
		consumption           uint64
		removedKeys           []string // ID and consumption fields
		someKey               string   // a field that must stay
	}{
		{meter.SCM, "17569243", "SCM", 101715, []string{"ID", "Consumption"}, "TamperPhy"},
		{meter.SCMPlus, "70123456", "SCM+", 987654, []string{"EndpointID", "Consumption"}, "EndpointType"},
		{meter.IDM, "33333333", "IDM", 4242424, []string{"ERTSerialNumber", "LastConsumptionCount"}, "ERTType"},
		{meter.NetIDM, "44444444", "NetIDM", 123456, []string{"ERTSerialNumber", "LastConsumption"}, "LastGeneration"},
		{meter.R900, "1550123456", "R900", 0x123456, []string{"ID", "Consumption"}, "Leak"},
		{meter.R900BCD, "1550123456", "R900BCD", 123456, []string{"ID", "Consumption"}, "Leak"},
	}
	for _, c := range cases {
		r, ok := got[key{c.protocol, c.id}]
		if !ok {
			t.Errorf("no %s reading for meter %s", c.protocol, c.id)
			continue
		}
		if r.MsgType != c.msgType || r.Consumption != c.consumption || !r.Time.Equal(now) {
			t.Errorf("%s %s: got type %s consumption %d time %v", c.protocol, c.id, r.MsgType, r.Consumption, r.Time)
		}
		for _, k := range c.removedKeys {
			if _, present := r.Attributes[k]; present {
				t.Errorf("%s: attribute %q should have been removed", c.protocol, k)
			}
		}
		if _, present := r.Attributes[c.someKey]; !present {
			t.Errorf("%s: attribute %q missing: %v", c.protocol, c.someKey, r.Attributes)
		}
		if len(r.Checksum) == 0 {
			t.Errorf("%s: empty checksum", c.protocol)
		}
	}
}

func TestAttributesMatchRtlamr2mqttEncoding(t *testing.T) {
	// rtlamr2mqtt published rtlamr's JSON fields; large integers and byte
	// arrays (base64) must come out unchanged when re-encoded.
	iq, _ := os.ReadFile(testfiles.Path(t, "synth_mixed_cl32.bin"))
	d, _ := New([]string{meter.IDM}, 32)
	for _, m := range decodeFile(t, d, iq) {
		r, err := ToReading(m, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if r.MeterID != "44444444" {
			continue
		}
		b, _ := json.Marshal(r.Attributes)
		var back map[string]any
		_ = json.Unmarshal(b, &back)
		if back["PowerOutageFlags"] != "AAAB4kAJ" {
			t.Errorf("PowerOutageFlags = %v", back["PowerOutageFlags"])
		}
		if s := string(b); !strings.Contains(s, `"Preamble":1431639715`) {
			t.Errorf("Preamble not encoded as an integer: %s", s)
		}
		return
	}
	t.Fatal("IDM reading for 44444444 not found")
}

func joinLines(lines []string) string {
	return "  " + strings.Join(lines, "\n  ")
}

func TestResetDiscardsPartialPacket(t *testing.T) {
	// The first half of a packet, a Reset (the receiver was reopened), then
	// unrelated samples: the half packet must not be completed with them.
	d, err := New([]string{meter.SCM}, 32)
	if err != nil {
		t.Fatal(err)
	}
	c := iqsynth.NewCapture(32, 1, 0)
	c.Chips(iqsynth.SCM{ID: 5, Type: 7, Consumption: 1}.Chips())
	iq := c.Bytes()
	bs := d.BlockSize()
	for len(iq)%bs != 0 {
		iq = append(iq, sdr.Silence)
	}
	half := (len(iq) / bs / 2) * bs

	var msgs []Message
	for off := 0; off < half; off += bs {
		msgs = append(msgs, d.Decode(iq[off:off+bs])...)
	}
	d.Reset()
	rest := iq[half:]
	for i := 0; i < d.FlushBytes(); i++ {
		rest = append(rest, sdr.Silence)
	}
	for len(rest)%bs != 0 {
		rest = append(rest, sdr.Silence)
	}
	for off := 0; off < len(rest); off += bs {
		msgs = append(msgs, d.Decode(rest[off:off+bs])...)
	}
	if len(msgs) != 0 {
		t.Fatalf("decoded %d messages across a Reset", len(msgs))
	}

	// And the decoder still works after a Reset.
	if n := len(decodeFile(t, d, c.Bytes())); n != 1 {
		t.Fatalf("after Reset: %d messages, want 1", n)
	}
}

func TestMeterIDZeroIsNotAReading(t *testing.T) {
	// An all-zero R900 frame is a valid Reed-Solomon codeword: noise or a
	// cold-started buffer can produce it. It must not become a reading.
	d, err := New([]string{meter.R900}, 32)
	if err != nil {
		t.Fatal(err)
	}
	c := iqsynth.NewCapture(32, 1, 0)
	c.Silence(5000)
	c.Chips(iqsynth.R900Chips(r900.R900{}))
	msgs := decodeFile(t, d, c.Bytes())
	if len(msgs) != 1 || msgs[0].MeterID() != 0 {
		t.Fatalf("setup: decoded %d messages", len(msgs))
	}
	if _, err := ToReading(msgs[0], time.Now()); !errors.Is(err, ErrNoMeterID) {
		t.Fatalf("ToReading = %v, want ErrNoMeterID", err)
	}
}
