package usb

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// fakeDevice scripts what a dongle does during ReadAsync.
type fakeDevice struct {
	mu      sync.Mutex
	calls   []string
	closed  bool
	cancel  chan struct{}
	stream  func(cb func([]byte), cancel <-chan struct{}) error // the ReadAsync body
	ignore  bool                                                // ignore CancelAsync (wedged)
	failCmd string                                              // configuration call to fail
}

func (f *fakeDevice) record(c string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
	if f.failCmd != "" && strings.HasPrefix(c, f.failCmd) {
		return errors.New("usb error -9")
	}
	return nil
}

func (f *fakeDevice) SetSampleRate(r uint32) error  { return f.record("rate " + strconv.Itoa(int(r))) }
func (f *fakeDevice) SetCenterFreq(hz uint32) error { return f.record("freq " + strconv.Itoa(int(hz))) }
func (f *fakeDevice) SetFreqCorrection(p int) error { return f.record("ppm " + strconv.Itoa(p)) }
func (f *fakeDevice) SetTunerGainMode(m bool) error {
	return f.record("manual " + map[bool]string{true: "1", false: "0"}[m])
}
func (f *fakeDevice) SetTunerGain(tenths int) error   { return f.record("gain " + strconv.Itoa(tenths)) }
func (f *fakeDevice) ResetBuffer() error              { return f.record("reset") }
func (f *fakeDevice) ReadAsync(cb func([]byte)) error { return f.stream(cb, f.cancel) }

func (f *fakeDevice) CancelAsync() error {
	_ = f.record("cancel")
	if !f.ignore {
		f.mu.Lock()
		select {
		case <-f.cancel:
		default:
			close(f.cancel)
		}
		f.mu.Unlock()
	}
	return nil
}

func (f *fakeDevice) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.calls = append(f.calls, "close")
	return nil
}

func (f *fakeDevice) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func newFake(stream func(cb func([]byte), cancel <-chan struct{}) error) *fakeDevice {
	return &fakeDevice{cancel: make(chan struct{}), stream: stream}
}

// chunks sends data in uneven pieces (USB transfer sizes never match the
// decoder's blocks), then waits for cancellation.
func chunks(data []byte, sizes ...int) func(func([]byte), <-chan struct{}) error {
	return func(cb func([]byte), cancel <-chan struct{}) error {
		for i := 0; len(data) > 0; i++ {
			n := min(sizes[i%len(sizes)], len(data))
			cb(append([]byte(nil), data[:n]...))
			data = data[n:]
		}
		<-cancel
		return nil
	}
}

func source(dev *fakeDevice) *Source {
	return &Source{
		DeviceIndex:     0,
		NoSampleTimeout: 200 * time.Millisecond,
		StopTimeout:     300 * time.Millisecond,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		open:            func(int) (device, error) { return dev, nil },
	}
}

type result struct {
	blocks [][]byte
	err    error
}

// run starts src, collects n blocks (then cancels), or until Run returns.
func run(t *testing.T, src *Source, tuning sdr.Tuning, bs, n int) result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan []byte)
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, tuning, bs, out) }()
	var res result
	for {
		select {
		case b := <-out:
			res.blocks = append(res.blocks, b)
			if n > 0 && len(res.blocks) == n {
				cancel()
			}
		case res.err = <-errCh:
			return res
		}
	}
}

var tuning = sdr.Tuning{CenterFreq: 912600155, SampleRate: 2359296, AutoGain: true}

func TestConfiguresThenStreamsBlocks(t *testing.T) {
	data := make([]byte, 40)
	for i := range data {
		data[i] = byte(i)
	}
	dev := newFake(chunks(data, 7, 3, 11))
	res := run(t, source(dev), tuning, 8, 5)

	if res.err != nil {
		t.Fatalf("Run = %v, want nil after cancel", res.err)
	}
	if got := bytes.Join(res.blocks, nil); !bytes.Equal(got, data) {
		t.Fatalf("blocks = %v, want the stream regrouped into 8-byte blocks", res.blocks)
	}
	for _, b := range res.blocks {
		if len(b) != 8 {
			t.Fatalf("block of %d bytes", len(b))
		}
	}
	calls := dev.log()
	want := []string{"rate 2359296", "freq 912600155", "manual 0", "reset", "cancel", "close"}
	if strings.Join(calls, ",") != strings.Join(want, ",") {
		t.Errorf("device calls = %v, want %v", calls, want)
	}
}

func TestManualGainAndCorrection(t *testing.T) {
	dev := newFake(chunks(make([]byte, 8), 8))
	tn := tuning
	tn.AutoGain, tn.Gain, tn.FreqCorrection = false, 197, -3
	run(t, source(dev), tn, 8, 1)

	calls := dev.log()
	want := []string{"rate 2359296", "freq 912600155", "ppm -3", "manual 1", "gain 197", "reset"}
	if strings.Join(calls[:len(want)], ",") != strings.Join(want, ",") {
		t.Errorf("device calls = %v, want prefix %v", calls, want)
	}
}

func TestNoSamplesIsAnError(t *testing.T) {
	// The dongle is open but delivers nothing: a stuck USB read.
	dev := newFake(func(_ func([]byte), cancel <-chan struct{}) error { <-cancel; return nil })
	res := run(t, source(dev), tuning, 8, 0)
	if !errors.Is(res.err, ErrNoSamples) {
		t.Fatalf("Run = %v, want ErrNoSamples", res.err)
	}
	if !dev.closed {
		t.Error("device not closed")
	}
}

func TestDeviceGoneIsAnError(t *testing.T) {
	// read_async returns on its own: the dongle was unplugged or failed.
	// The samples queued before the failure are real and still delivered,
	// even when the error and the chunks are ready at the same moment.
	dev := newFake(func(cb func([]byte), _ <-chan struct{}) error {
		for range 5 {
			cb(make([]byte, 8))
		}
		return errors.New("libusb error -4")
	})
	res := run(t, source(dev), tuning, 8, 0)
	if res.err == nil || !strings.Contains(res.err.Error(), "-4") {
		t.Fatalf("Run = %v, want the read error", res.err)
	}
	if len(res.blocks) != 5 {
		t.Errorf("%d blocks before the failure, want 5", len(res.blocks))
	}
	if !dev.closed {
		t.Error("device not closed")
	}
}

func TestWedgedCancelIsReported(t *testing.T) {
	// cancel_async does not stop read_async: the C call is stuck. Run must
	// return (leaving the device) instead of hanging.
	release := make(chan struct{})
	defer close(release)
	dev := newFake(func(_ func([]byte), _ <-chan struct{}) error { <-release; return nil })
	dev.ignore = true
	start := time.Now()
	res := run(t, source(dev), tuning, 8, 0) // no samples -> stop -> wedged
	if !errors.Is(res.err, ErrWedged) {
		t.Fatalf("Run = %v, want ErrWedged", res.err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("took %v", d)
	}
	if dev.closed {
		t.Error("a device whose read is still running must not be closed")
	}
}

func TestConfigurationErrorClosesDevice(t *testing.T) {
	dev := newFake(chunks(nil, 1))
	dev.failCmd = "freq"
	res := run(t, source(dev), tuning, 8, 0)
	if res.err == nil || !strings.Contains(res.err.Error(), "center frequency") {
		t.Fatalf("Run = %v", res.err)
	}
	if !dev.closed {
		t.Error("device not closed")
	}
}

func TestOpenError(t *testing.T) {
	src := source(nil)
	src.open = func(int) (device, error) { return nil, ErrNoDevice }
	res := run(t, src, tuning, 8, 0)
	if !errors.Is(res.err, ErrNoDevice) {
		t.Fatalf("Run = %v", res.err)
	}
}

func TestCallbackNeverBlocks(t *testing.T) {
	// Nobody reads the blocks: the callback must still return at once (it
	// runs inside libusb's event loop; blocking it would also block
	// cancel_async). Excess data is dropped and counted.
	cbReturned := make(chan int, 1)
	dev := newFake(func(cb func([]byte), cancel <-chan struct{}) error {
		for i := 0; i < 10000; i++ {
			cb(make([]byte, 64))
		}
		cbReturned <- 1
		<-cancel
		return nil
	})
	src := source(dev)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, tuning, 64, make(chan []byte)) }() // never read
	select {
	case <-cbReturned:
	case <-time.After(2 * time.Second):
		t.Fatal("callback blocked")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run = %v", err)
	}
	if src.Dropped() == 0 {
		t.Error("no drops counted")
	}
}

func TestFallingBehindIsLogged(t *testing.T) {
	// A slow consumer (decoder on a weak CPU) makes the callback drop data;
	// that must show in the log, not only in a counter (rtlamr2mqtt #415).
	dev := newFake(func(cb func([]byte), cancel <-chan struct{}) error {
		for {
			select {
			case <-cancel:
				return nil
			default:
				cb(make([]byte, 64))
			}
		}
	})
	src := source(dev)
	var logs syncBuffer
	src.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	src.DropReport = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan []byte)
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, tuning, 64, out) }()
	deadline := time.After(3 * time.Second)
	for !strings.Contains(logs.String(), "decoder cannot keep up") {
		select {
		case <-out:
			time.Sleep(2 * time.Millisecond) // slow consumer
		case <-deadline:
			t.Fatalf("no drop warning; dropped %d bytes; log:\n%s", src.Dropped(), logs.String())
		}
	}
	cancel()
	for {
		select {
		case <-out: // let a blocked send finish
		case err := <-errCh:
			if err != nil {
				t.Fatalf("Run = %v", err)
			}
			return
		}
	}
}

// syncBuffer is a bytes.Buffer safe for a logger and a reader.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestSteadySamplesKeepWatchdogQuiet(t *testing.T) {
	// Data every 50 ms for well over NoSampleTimeout (200 ms): no error.
	dev := newFake(func(cb func([]byte), cancel <-chan struct{}) error {
		for {
			select {
			case <-cancel:
				return nil
			case <-time.After(50 * time.Millisecond):
				cb(make([]byte, 8))
			}
		}
	})
	res := run(t, source(dev), tuning, 8, 12) // ~600 ms of blocks, then cancel
	if res.err != nil {
		t.Fatalf("Run = %v, want nil", res.err)
	}
}

func TestFirstSamplesAreLogged(t *testing.T) {
	// Without this line a working receiver with no meter in range is a
	// silent log, indistinguishable from a stuck one.
	dev := newFake(chunks(make([]byte, 64), 16))
	src := source(dev)
	var logs syncBuffer
	src.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	if res := run(t, src, tuning, 16, 4); res.err != nil {
		t.Fatalf("Run = %v", res.err)
	}
	got := logs.String()
	if n := strings.Count(got, `msg="receiving samples"`); n != 1 {
		t.Fatalf("%d \"receiving samples\" lines, want 1; log:\n%s", n, got)
	}
	for _, want := range []string{"center_freq=912600155", "sample_rate=2359296", "gain=auto"} {
		if !strings.Contains(got, want) {
			t.Errorf("log lacks %s:\n%s", want, got)
		}
	}
}
