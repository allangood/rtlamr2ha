package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/decode"
	"github.com/allangood/rtlamr2ha/internal/iqsynth"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
	"github.com/allangood/rtlamr2ha/internal/testfiles"
)

// summary is a compact, comparable view of a reading.
func summary(r meter.Reading) string {
	return fmt.Sprintf("%s:%s=%d", r.Protocol, r.MeterID, r.Consumption)
}

// runPipeline replays a capture and returns the readings in order.
func runPipeline(t *testing.T, p *Pipeline) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	out := make(chan meter.Reading, 100)
	if err := p.Run(ctx, out); err != nil {
		t.Fatalf("Run: %v", err)
	}
	close(out)
	var got []string
	for r := range out {
		got = append(got, summary(r))
	}
	return got
}

func newReplay(t *testing.T, path string, protocols []string, chipLength int) (*Pipeline, *decode.Decoder) {
	t.Helper()
	dec, err := decode.New(protocols, chipLength)
	if err != nil {
		t.Fatal(err)
	}
	return &Pipeline{
		Source:  &sdr.FileSource{Path: path, PadBytes: dec.FlushBytes()},
		Decoder: dec,
	}, dec
}

func TestPipelineFiltersByProtocolAndMeterID(t *testing.T) {
	p, _ := newReplay(t, testfiles.Path(t, "synth_mixed_cl32.bin"), []string{meter.SCM, meter.IDM, meter.NetIDM}, 32)
	p.Meters = []MeterKey{
		{meter.SCM, "17569243"},
		{meter.IDM, "33333333"},
		{meter.NetIDM, "44444444"},
	}
	p.Unique = true

	got := runPipeline(t, p)
	// IDM and NetIDM share a frame format: meter 33333333's IDM packet also
	// decodes as NetIDM and 44444444's NetIDM packet as IDM. Matching on
	// (protocol, ID) keeps only the real ones. The repeated identical SCM
	// transmission is suppressed by Unique.
	want := []string{
		"scm:17569243=101714",
		"idm:33333333=4242424",
		"netidm:44444444=123456",
		"scm:17569243=101715",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("readings:\n got %v\nwant %v", got, want)
	}
}

func TestPipelineWithoutUniqueReportsRepeats(t *testing.T) {
	p, _ := newReplay(t, testfiles.Path(t, "synth_mixed_cl32.bin"), []string{meter.SCM}, 32)
	p.Meters = []MeterKey{{meter.SCM, "17569243"}}

	got := runPipeline(t, p)
	want := []string{"scm:17569243=101714", "scm:17569243=101714", "scm:17569243=101715"}
	if !slices.Equal(got, want) {
		t.Fatalf("readings:\n got %v\nwant %v", got, want)
	}
}

func TestPipelineListenModeReportsEveryMeter(t *testing.T) {
	p, _ := newReplay(t, testfiles.Path(t, "synth_mixed_cl32.bin"), meter.ListenProtocols, 32)
	p.Unique = true // no Meters: listen mode

	got := runPipeline(t, p)
	for _, want := range []string{
		"scm:17569243=101714", "scm+:70123456=987654", "idm:33333333=4242424", "r900:1550123456=1193046",
	} {
		if !slices.Contains(got, want) {
			t.Errorf("listen mode missed %s; got %v", want, got)
		}
	}
}

func TestPipelineReportsPacketAtVeryEndOfStream(t *testing.T) {
	c := iqsynth.NewCapture(72, 1, 0)
	c.Chips(iqsynth.SCM{ID: 5, Type: 7, Consumption: 77}.Chips()) // no trailing silence
	path := filepath.Join(t.TempDir(), "end.bin")
	if err := os.WriteFile(path, c.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	p, _ := newReplay(t, path, meter.Protocols, 72)
	got := runPipeline(t, p)
	if !slices.Equal(got, []string{"scm:5=77"}) {
		t.Fatalf("got %v", got)
	}
}

func TestPipelineDropsOldestWhenOutputIsFull(t *testing.T) {
	c := iqsynth.NewCapture(32, 1, 0)
	for i := 1; i <= 5; i++ {
		c.Silence(20000)
		c.Chips(iqsynth.SCM{ID: uint32(i), Type: 7, Consumption: uint32(i)}.Chips())
	}
	path := filepath.Join(t.TempDir(), "five.bin")
	if err := os.WriteFile(path, c.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	p, _ := newReplay(t, path, []string{meter.SCM}, 32)

	out := make(chan meter.Reading, 2) // nobody reads until Run returns
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Run(ctx, out); err != nil {
		t.Fatal(err)
	}
	close(out)
	var got []string
	for r := range out {
		got = append(got, summary(r))
	}
	if want := []string{"scm:4=4", "scm:5=5"}; !slices.Equal(got, want) {
		t.Fatalf("kept %v, want newest %v", got, want)
	}
}

type failingSource struct{ err error }

func (f failingSource) Run(context.Context, sdr.Tuning, int, chan<- []byte) error { return f.err }

func TestPipelineReturnsSourceError(t *testing.T) {
	dec, _ := decode.New([]string{meter.SCM}, 32)
	boom := errors.New("usb exploded")
	p := &Pipeline{Source: failingSource{boom}, Decoder: dec, Backoff: []time.Duration{}} // no retries

	err := p.Run(context.Background(), make(chan meter.Reading, 1))
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
}

// endlessSource streams silence until cancelled.
type endlessSource struct{}

func (endlessSource) Run(ctx context.Context, _ sdr.Tuning, bs int, out chan<- []byte) error {
	for {
		block := make([]byte, bs)
		for i := range block {
			block[i] = sdr.Silence
		}
		if !sdr.Send(ctx, out, block) {
			return nil
		}
	}
}

func TestPipelineStopsOnCancel(t *testing.T) {
	dec, _ := decode.New([]string{meter.SCM}, 32)
	p := &Pipeline{Source: endlessSource{}, Decoder: dec}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- p.Run(ctx, make(chan meter.Reading, 1)) }()
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// tuningSource records the tuning it was started with.
type tuningSource struct{ got *sdr.Tuning }

func (s tuningSource) Run(_ context.Context, t sdr.Tuning, _ int, _ chan<- []byte) error {
	*s.got = t
	return sdr.ErrEndOfStream
}

func TestPipelineTuning(t *testing.T) {
	dec, _ := decode.New([]string{meter.SCM}, 72)

	var got sdr.Tuning
	p := &Pipeline{Source: tuningSource{&got}, Decoder: dec}
	if err := p.Run(context.Background(), make(chan meter.Reading, 1)); err != nil {
		t.Fatal(err)
	}
	if got != dec.Tuning() {
		t.Errorf("default tuning = %+v, want decoder's %+v", got, dec.Tuning())
	}

	manual := dec.Tuning()
	manual.AutoGain, manual.Gain = false, 197
	p = &Pipeline{Source: tuningSource{&got}, Decoder: dec, Tuning: &manual}
	if err := p.Run(context.Background(), make(chan meter.Reading, 1)); err != nil {
		t.Fatal(err)
	}
	if got != manual {
		t.Errorf("override tuning = %+v, want %+v", got, manual)
	}
}
