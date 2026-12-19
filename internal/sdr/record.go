package sdr

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// RecordingMeta describes a recording; it is saved next to it as
// <path>.json. Everything needed to replay the capture is here.
type RecordingMeta struct {
	Format     string    `json:"format"`
	SampleRate uint32    `json:"sample_rate"`
	CenterFreq uint32    `json:"center_freq"`
	ChipLength int       `json:"chip_length"` // rtlamr -symbollength; replay with --symbol-length
	Gain       string    `json:"gain"`        // "auto" or "<dB> dB"
	Started    time.Time `json:"started"`
	Bytes      int64     `json:"bytes"`
	Version    string    `json:"rtlamr2ha_version"`
}

// Recorder is a Source that writes the first Limit bytes of the samples
// passing through it to a file, for bug reports and new-protocol work. The
// stream reaching the consumer is unchanged; recording continues across Run
// calls (pipeline rounds) until the limit. Call Close when done.
type Recorder struct {
	Source Source
	Path   string
	Limit  int64
	Meta   RecordingMeta // ChipLength and Version; the rest is filled in

	// OnDone, if set, is called once when the limit is reached and the
	// recording is saved (not on Close).
	OnDone func(path string, bytes int64)

	mu      sync.Mutex
	file    *os.File
	w       *bufio.Writer
	written int64
	done    bool
}

var _ Source = (*Recorder)(nil)

// Run implements Source.
func (r *Recorder) Run(ctx context.Context, tuning Tuning, blockSize int, out chan<- []byte) error {
	if err := r.open(tuning); err != nil {
		return err
	}

	mid := make(chan []byte)
	errCh := make(chan error, 1)
	go func() { errCh <- r.Source.Run(ctx, tuning, blockSize, mid) }()

	for {
		select {
		case block := <-mid:
			finished, err := r.write(block)
			if err != nil {
				return fmt.Errorf("record samples: %w", err)
			}
			if finished && r.OnDone != nil {
				r.OnDone(r.Path, r.Limit)
			}
			if !Send(ctx, out, block) {
				return <-errCh // the inner source stops on the same ctx
			}
		case err := <-errCh:
			return err
		}
	}
}

// Done reports whether the recording reached its limit (and was saved).
func (r *Recorder) Done() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.done
}

// Close finishes the recording: flushes the samples and writes the metadata.
func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.finish()
}

func (r *Recorder) open(tuning Tuning) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file != nil || r.done {
		return nil
	}
	f, err := os.Create(r.Path)
	if err != nil {
		return fmt.Errorf("create recording: %w", err)
	}
	r.file, r.w = f, bufio.NewWriterSize(f, 1<<20)

	r.Meta.Format = "uint8 IQ interleaved"
	r.Meta.SampleRate = tuning.SampleRate
	r.Meta.CenterFreq = tuning.CenterFreq
	r.Meta.Gain = "auto"
	if !tuning.AutoGain {
		r.Meta.Gain = strconv.FormatFloat(float64(tuning.Gain)/10, 'f', -1, 64) + " dB"
	}
	r.Meta.Started = time.Now().UTC().Truncate(time.Second)
	// Written now too, so an interrupted recording is still usable.
	return r.writeMeta()
}

// write records block (up to the limit), reporting whether this write
// completed the recording.
func (r *Recorder) write(block []byte) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done || r.w == nil {
		return false, nil
	}
	if room := r.Limit - r.written; int64(len(block)) > room {
		block = block[:room]
	}
	n, err := r.w.Write(block)
	r.written += int64(n)
	if err != nil {
		return false, err
	}
	if r.written >= r.Limit {
		return true, r.finish()
	}
	return false, nil
}

// finish flushes, writes the metadata and closes the file. r.mu is held.
func (r *Recorder) finish() error {
	if r.file == nil {
		return nil
	}
	err := r.w.Flush()
	if cerr := r.file.Close(); err == nil {
		err = cerr
	}
	r.file, r.w, r.done = nil, nil, true
	if merr := r.writeMeta(); err == nil {
		err = merr
	}
	return err
}

func (r *Recorder) writeMeta() error {
	r.Meta.Bytes = r.written
	b, err := json.MarshalIndent(r.Meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(r.Path+".json", append(b, '\n'), 0o644)
}
