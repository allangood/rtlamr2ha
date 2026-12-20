// Package usb is the RTL-SDR dongle Source, through librtlsdr (cgo).
//
// Samples are read with rtlsdr_read_async and stopped with
// rtlsdr_cancel_async, like rtl_tcp: the synchronous read has no timeout and
// hangs forever on a wedged dongle. The librtlsdr calls are behind the small
// device interface; everything else (tuning order, block assembly, the
// no-samples watchdog, wedge detection) is plain Go and tested with a fake
// device.
package usb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// Errors Run can return.
var (
	// ErrNoDevice means no RTL-SDR dongle was found.
	ErrNoDevice = errors.New("no RTL-SDR dongle found (is it plugged in, and passed through to the container?)")
	// ErrNoSamples means the dongle stopped delivering samples.
	ErrNoSamples = errors.New("RTL-SDR delivered no samples")
	// ErrWedged means the USB read could not be stopped. The device is left
	// open; the process should exit so the dongle can be reset.
	ErrWedged = errors.New("RTL-SDR read did not stop when cancelled (dongle wedged)")
	// ErrNotSupported is returned by builds without cgo.
	ErrNotSupported = errors.New("this build has no USB support (built without cgo); only --replay works")
)

// Defaults for Source.
const (
	DefaultNoSampleTimeout = 5 * time.Second // as rtlamr's read deadline
	// DefaultDropReport is how often, at most, dropped samples are logged.
	DefaultDropReport  = 30 * time.Second
	DefaultStopTimeout = 5 * time.Second
	chunkQueue         = 64 // USB transfers buffered between callback and Run
)

// device is the part of librtlsdr the Source uses.
type device interface {
	SetSampleRate(rate uint32) error
	SetCenterFreq(hz uint32) error
	SetFreqCorrection(ppm int) error
	SetTunerGainMode(manual bool) error
	SetTunerGain(tenthsDB int) error
	ResetBuffer() error
	// ReadAsync calls cb with each USB transfer until CancelAsync; cb must
	// not keep the slice. It returns when cancelled or on failure.
	ReadAsync(cb func([]byte)) error
	CancelAsync() error
	Close() error
}

// Source reads from an RTL-SDR dongle. It implements sdr.Source.
type Source struct {
	DeviceIndex     int           // as enumerated by librtlsdr
	NoSampleTimeout time.Duration // DefaultNoSampleTimeout when 0
	StopTimeout     time.Duration // DefaultStopTimeout when 0
	DropReport      time.Duration // DefaultDropReport when 0
	Logger          *slog.Logger  // nil: slog.Default()

	open    func(index int) (device, error) // nil: librtlsdr
	dropped atomic.Int64
}

var _ sdr.Source = (*Source)(nil)

// Dropped returns how many bytes were discarded because the consumer fell
// behind (the USB callback must never block).
func (s *Source) Dropped() int64 { return s.dropped.Load() }

// Run implements sdr.Source: open, tune, stream blocks, close.
func (s *Source) Run(ctx context.Context, tuning sdr.Tuning, blockSize int, out chan<- []byte) error {
	log := s.Logger
	if log == nil {
		log = slog.Default()
	}
	open := s.open
	if open == nil {
		open = openDevice
	}
	noSamples := orDefault(s.NoSampleTimeout, DefaultNoSampleTimeout)
	stopTimeout := orDefault(s.StopTimeout, DefaultStopTimeout)
	dropReport := orDefault(s.DropReport, DefaultDropReport)

	dev, err := open(s.DeviceIndex)
	if err != nil {
		return err
	}
	if err := configure(dev, tuning); err != nil {
		_ = dev.Close()
		return err
	}

	// The callback runs inside libusb's event handling: it only copies and
	// hands off, never blocks (else cancel_async could never complete).
	chunks := make(chan []byte, chunkQueue)
	readDone := make(chan error, 1)
	go func() {
		readDone <- dev.ReadAsync(func(buf []byte) {
			c := append([]byte(nil), buf...)
			select {
			case chunks <- c:
			default:
				s.dropped.Add(int64(len(c)))
			}
		})
	}()

	// stop cancels the read and closes the device, unless the read does not
	// stop: then the device is left alone and ErrWedged returned.
	stop := func(reason error) error {
		_ = dev.CancelAsync()
		select {
		case err := <-readDone:
			if err != nil { // read_async reports the cancellation itself
				log.Debug("RTL-SDR read ended", slog.Any("error", err))
			}
			_ = dev.Close()
			return reason
		case <-time.After(stopTimeout):
			log.Error("RTL-SDR read did not stop; leaving the device open", slog.Duration("waited", stopTimeout))
			return ErrWedged
		}
	}

	// Drops mean the decoder cannot keep up with the sample rate (a slow
	// CPU): meters are missed without any other sign (rtlamr2mqtt #415).
	// The loop only stalls while the decoder is behind, so the check runs
	// on the next chunk, at most once per dropReport.
	reported, lastReport := s.dropped.Load(), time.Now()
	reportDrops := func() {
		if time.Since(lastReport) < dropReport {
			return
		}
		if n := s.dropped.Load(); n > reported {
			log.Warn("samples dropped: the decoder cannot keep up with the receiver (CPU too slow or too busy?)",
				slog.Int64("bytes", n-reported), slog.Duration("in", time.Since(lastReport).Round(time.Second)))
			reported = n
		}
		lastReport = time.Now()
	}

	timer := time.NewTimer(noSamples)
	defer timer.Stop()
	block := make([]byte, 0, blockSize)
	first := true
	// push regroups a USB chunk into decoder blocks. It reports false if ctx
	// ended while a block was being handed on.
	push := func(c []byte) bool {
		if first {
			// Proof that the dongle streams: without it, a working
			// receiver with no meter in range leaves a silent log.
			first = false
			log.Info("receiving samples", slog.Uint64("center_freq", uint64(tuning.CenterFreq)),
				slog.Uint64("sample_rate", uint64(tuning.SampleRate)), slog.String("gain", gainText(tuning)))
		}
		for len(c) > 0 {
			n := min(blockSize-len(block), len(c))
			block = append(block, c[:n]...)
			c = c[n:]
			if len(block) == blockSize {
				if !sdr.Send(ctx, out, block) {
					return false
				}
				block = make([]byte, 0, blockSize)
			}
		}
		return true
	}
	for {
		select {
		case <-ctx.Done():
			return stop(nil)
		case <-timer.C:
			return stop(fmt.Errorf("%w for %v", ErrNoSamples, noSamples))
		case err := <-readDone:
			// The callback can no longer run: hand on what it queued before
			// the failure (select may pick readDone over waiting chunks).
			for drained := false; !drained; {
				select {
				case c := <-chunks:
					drained = !push(c)
				default:
					drained = true
				}
			}
			_ = dev.Close()
			if err == nil {
				err = errors.New("read stopped unexpectedly")
			}
			return fmt.Errorf("RTL-SDR read failed (dongle unplugged?): %w", err)
		case c := <-chunks:
			timer.Reset(noSamples)
			reportDrops()
			if !push(c) {
				return stop(nil)
			}
		}
	}
}

// configure tunes the dongle like rtl_tcp: sample rate, frequency,
// correction, gain, then resets the buffer so no stale samples come out.
func configure(dev device, t sdr.Tuning) error {
	if err := dev.SetSampleRate(t.SampleRate); err != nil {
		return fmt.Errorf("set sample rate %d: %w", t.SampleRate, err)
	}
	if err := dev.SetCenterFreq(t.CenterFreq); err != nil {
		return fmt.Errorf("set center frequency %d: %w", t.CenterFreq, err)
	}
	if t.FreqCorrection != 0 {
		if err := dev.SetFreqCorrection(int(t.FreqCorrection)); err != nil {
			return fmt.Errorf("set frequency correction %d ppm: %w", t.FreqCorrection, err)
		}
	}
	if err := dev.SetTunerGainMode(!t.AutoGain); err != nil {
		return fmt.Errorf("set gain mode: %w", err)
	}
	if !t.AutoGain {
		if err := dev.SetTunerGain(int(t.Gain)); err != nil {
			return fmt.Errorf("set gain %.1f dB: %w", float64(t.Gain)/10, err)
		}
	}
	if err := dev.ResetBuffer(); err != nil {
		return fmt.Errorf("reset buffer: %w", err)
	}
	return nil
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// DeviceInfo describes a dongle found on the USB bus.
type DeviceInfo struct {
	Index        int
	Name         string
	Manufacturer string
	Product      string
	Serial       string
}

// gainText renders the gain for the log: "auto" or dB.
func gainText(t sdr.Tuning) string {
	if t.AutoGain {
		return "auto"
	}
	return fmt.Sprintf("%.1fdB", float64(t.Gain)/10)
}
