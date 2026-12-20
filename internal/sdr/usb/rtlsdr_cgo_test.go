//go:build cgo

package usb

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// The real librtlsdr, on a host without a dongle (CI, the dev container).
func TestLibrtlsdrWithoutDongle(t *testing.T) {
	devices, err := ListDevices()
	if err != nil {
		t.Fatal(err)
	}
	if len(devices) > 0 {
		t.Skipf("a dongle is attached (%+v); see TestHardware", devices[0])
	}
	if _, err := openDevice(0); !errors.Is(err, ErrNoDevice) {
		t.Fatalf("openDevice = %v, want ErrNoDevice", err)
	}
	src := &Source{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := src.Run(context.Background(), sdr.Tuning{}, 1024, make(chan []byte)); !errors.Is(err, ErrNoDevice) {
		t.Fatalf("Run = %v, want ErrNoDevice", err)
	}
}

// The librtlsdr callback path (C trampoline -> exported Go function ->
// cgo.Handle -> closure) works, without hardware.
func TestCallbackPlumbing(t *testing.T) {
	want := []byte{0, 1, 2, 127, 128, 255}
	var got []byte
	callThroughTrampoline(want, func(b []byte) { got = append([]byte(nil), b...) })
	if string(got) != string(want) {
		t.Fatalf("callback got %v, want %v", got, want)
	}
}

// TestHardware streams from a real dongle. It runs only when asked:
//
//	scripts/dev env RTLSDR_HARDWARE=1 go test -v -run TestHardware ./internal/sdr/usb/
func TestHardware(t *testing.T) {
	if os.Getenv("RTLSDR_HARDWARE") == "" {
		t.Skip("set RTLSDR_HARDWARE=1 with a dongle attached")
	}
	devices, err := ListDevices()
	if err != nil || len(devices) == 0 {
		t.Fatalf("no dongle: %v", err)
	}
	for _, d := range devices {
		t.Logf("found #%d %s (%s %s, serial %s)", d.Index, d.Name, d.Manufacturer, d.Product, d.Serial)
	}

	tuning := sdr.Tuning{CenterFreq: 912600155, SampleRate: 2359296, AutoGain: true}
	const blockSize = 16384
	src := &Source{Logger: slog.Default()}
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan []byte, 256)
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, tuning, blockSize, out) }()

	// The clock starts at the first block: opening and tuning the device (the
	// R820T takes a few hundred ms) is not part of the streaming rate.
	const measure = 3 * time.Second
	var deadline <-chan time.Time
	var got int
	var start time.Time
loop:
	for {
		select {
		case b := <-out:
			if deadline == nil {
				start, deadline = time.Now(), time.After(measure)
				t.Logf("first block after open+tune")
				continue
			}
			got += len(b)
		case err := <-errCh:
			t.Fatalf("Run stopped early: %v", err)
		case <-deadline:
			break loop
		}
	}
	elapsed := time.Since(start)
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run after cancel = %v (a wedged cancel shows here)", err)
	}

	rate := float64(got) / 2 / elapsed.Seconds()
	t.Logf("received %d bytes in %v: %.0f samples/s (requested %d), dropped %d bytes",
		got, elapsed, rate, tuning.SampleRate, src.Dropped())
	if rate < 0.9*float64(tuning.SampleRate) {
		t.Errorf("sample rate %.0f is below 90%% of %d", rate, tuning.SampleRate)
	}
}
