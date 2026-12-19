// Package app wires the receive pipeline: sample source, decoder, meter
// filtering, and delivery of readings to consumers.
package app

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/allangood/rtlamr2ha/internal/decode"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// MeterKey identifies a meter. The protocol is part of the key because some
// protocols share a frame format (IDM/NetIDM, R900/R900BCD): one
// transmission decodes as both, and only the configured protocol is right.
type MeterKey struct {
	Protocol string
	ID       string
}

// Pipeline receives and decodes transmissions and emits readings.
type Pipeline struct {
	Source  sdr.Source
	Decoder *decode.Decoder

	// Tuning overrides the decoder's tuning (e.g. manual gain). nil uses
	// Decoder.Tuning().
	Tuning *sdr.Tuning

	// Meters to report. Empty means listen mode: report every meter.
	Meters []MeterKey

	// Unique suppresses a reading whose content (checksum) is unchanged since
	// the meter's previous reading, like rtlamr -unique (which rtlamr2mqtt
	// always enabled).
	Unique bool

	Logger *slog.Logger          // nil: slog.Default()
	Now    func() time.Time      // nil: time.Now
	lastCk map[MeterKey][]byte   // Unique state
	wanted map[MeterKey]struct{} // Meters as a set
}

// blockQueue is the number of sample blocks buffered between the source and
// the decoder (a few ms of samples each).
const blockQueue = 16

// Run streams until ctx is cancelled (returns nil), a finite source ends
// (returns nil once every block is decoded), or the source fails (returns its
// error). Readings are sent to out; when out is full the oldest queued
// reading is dropped, so a slow consumer never stalls the receiver. Run does
// not close out, which must be buffered.
func (p *Pipeline) Run(ctx context.Context, out chan meter.Reading) error {
	if cap(out) == 0 {
		return errors.New("pipeline: output channel must be buffered")
	}
	p.init()

	blocks := make(chan []byte, blockQueue)
	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		defer close(blocks)
		tuning := p.Decoder.Tuning()
		if p.Tuning != nil {
			tuning = *p.Tuning
		}
		err := p.Source.Run(gctx, tuning, p.Decoder.BlockSize(), blocks)
		if errors.Is(err, sdr.ErrEndOfStream) {
			return nil
		}
		return err
	})

	g.Go(func() error {
		for block := range blocks {
			for _, msg := range p.Decoder.Decode(block) {
				p.handle(msg, out)
			}
		}
		return nil
	})

	return g.Wait()
}

func (p *Pipeline) init() {
	if p.Logger == nil {
		p.Logger = slog.Default()
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	p.lastCk = map[MeterKey][]byte{}
	p.wanted = map[MeterKey]struct{}{}
	for _, m := range p.Meters {
		p.wanted[m] = struct{}{}
	}
}

func (p *Pipeline) handle(msg decode.Message, out chan meter.Reading) {
	r, err := decode.ToReading(msg, p.Now())
	if err != nil {
		p.Logger.Warn("cannot convert message", slog.Any("error", err))
		return
	}
	key := MeterKey{r.Protocol, r.MeterID}
	if len(p.wanted) > 0 {
		if _, ok := p.wanted[key]; !ok {
			return
		}
	}
	if p.Unique {
		if prev, ok := p.lastCk[key]; ok && bytes.Equal(prev, r.Checksum) {
			return
		}
		p.lastCk[key] = r.Checksum
	}
	p.Logger.Debug("reading",
		slog.String("protocol", r.Protocol), slog.String("meter_id", r.MeterID),
		slog.Uint64("consumption", r.Consumption))
	p.emit(r, out)
}

// emit sends r, dropping the oldest queued reading if out is full.
func (p *Pipeline) emit(r meter.Reading, out chan meter.Reading) {
	for {
		select {
		case out <- r:
			return
		default:
		}
		select {
		case old := <-out:
			p.Logger.Warn("reading queue full, dropped oldest reading",
				slog.String("protocol", old.Protocol), slog.String("meter_id", old.MeterID))
		default:
		}
	}
}
