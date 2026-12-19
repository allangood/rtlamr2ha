// Package sdr defines where IQ samples come from. A Source tunes a receiver and
// streams fixed-size blocks of interleaved unsigned 8-bit IQ samples (the
// RTL2832U native format: I0 Q0 I1 Q1 ..., 127.5 = zero).
package sdr

import (
	"context"
	"errors"
)

// Tuning is the receiver configuration a Source applies before streaming.
type Tuning struct {
	CenterFreq uint32 // Hz
	SampleRate uint32 // samples per second

	// Gain in tenths of a dB (197 = 19.7 dB). Ignored when AutoGain is set.
	Gain     int32
	AutoGain bool

	FreqCorrection int32 // ppm
}

// Source produces IQ sample blocks.
type Source interface {
	// Run opens and tunes the receiver, then sends blocks of exactly blockSize
	// bytes to out until ctx is cancelled, the stream ends, or an error occurs.
	// The receiver is closed before Run returns, so calling Run again reopens
	// it (this is how the sleep cycle works).
	//
	// Each block is a fresh slice owned by the receiver of out.
	//
	// Run returns nil when ctx is cancelled, ErrEndOfStream when a finite stream
	// (a file) is exhausted, and any other error on failure. Run never closes
	// out.
	Run(ctx context.Context, tuning Tuning, blockSize int, out chan<- []byte) error
}

// ErrEndOfStream is returned by finite sources (files) when all samples were
// sent. It is deliberately not io.EOF: a network source that hits io.EOF has
// lost its server, which is a failure, not the end of the data.
var ErrEndOfStream = errors.New("end of sample stream")

// Send delivers a block to out, giving up if ctx is cancelled first. It
// reports whether the block was delivered.
func Send(ctx context.Context, out chan<- []byte, block []byte) bool {
	select {
	case out <- block:
		return true
	case <-ctx.Done():
		return false
	}
}
