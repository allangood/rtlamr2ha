// Package app wires the receive pipeline: sample source, decoder, meter
// filtering, and delivery of readings to consumers.
package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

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

	// SleepFor closes the receiver for this long once every meter in Meters
	// has reported, or after MaxListen (rtlamr2mqtt's sleep_for).
	// 0 = receive continuously.
	SleepFor time.Duration

	// MaxListen bounds a round when SleepFor is set: the receiver sleeps
	// after this long even if some meters have not reported, so one meter
	// that rarely transmits cannot keep it open. 0 = DefaultMaxListen.
	MaxListen time.Duration

	// Watchdog restarts the receiver when no meter in Meters (any meter in
	// listen mode) was heard for this long. 0 = off.
	Watchdog time.Duration

	// Backoff is the wait before each restart after a failed round. Once the
	// steps are used up the last one repeats: the receiver is retried
	// forever. nil = DefaultBackoff, empty = return the first failure.
	Backoff []time.Duration

	// Heartbeat is how often a "receiver alive" line reports what the
	// receiver got while it was open: samples, decoded packets, configured
	// meters heard and other meters. It tells "nothing in range" from "wrong
	// meter ID" from "working". 0 = DefaultHeartbeat, negative = off.
	Heartbeat time.Duration

	// StopTimeout bounds how long the source may take to stop when told to.
	// 0 = DefaultStopTimeout.
	StopTimeout time.Duration

	Logger *slog.Logger          // nil: slog.Default()
	Now    func() time.Time      // nil: time.Now
	lastCk map[MeterKey][]byte   // Unique state
	wanted map[MeterKey]struct{} // Meters as a set
	beat   beat                  // Heartbeat counters
}

// beat counts what the receiver got since the last heartbeat.
type beat struct {
	since   time.Time
	samples int64
	packets int
	heard   map[MeterKey]struct{} // configured meters (every meter in listen mode)
	others  map[MeterKey]struct{} // meters not configured
}

func (b *beat) reset(now time.Time) {
	*b = beat{since: now, heard: map[MeterKey]struct{}{}, others: map[MeterKey]struct{}{}}
}

// blockQueue is the number of sample blocks buffered between the source and
// the decoder (a few ms of samples each).
const blockQueue = 16

// DefaultBackoff is rtlamr2mqtt's restart schedule: after a failed round,
// wait 2 s, then 5, 10, 20, then every 30 s for as long as it keeps failing.
//
// Run never gives up on a failing receiver: exiting would hand recovery to
// the Home Assistant Supervisor, whose watchdog makes 10 restarts per 30
// minutes and then leaves the add-on stopped for good
// (home-assistant/supervisor#7190, rtlamr2mqtt #441 and #482). Retrying
// in-process recovers by itself once the dongle is replugged.
var DefaultBackoff = []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second}

// DefaultMaxListen is MaxListen's default: rtlamr2mqtt users got the same
// bound from rtlamr's -duration=300s.
const DefaultMaxListen = 5 * time.Minute

// DefaultHeartbeat is Heartbeat's default.
const DefaultHeartbeat = 5 * time.Minute

// DefaultStopTimeout bounds how long a receiver may take to stop.
const DefaultStopTimeout = 10 * time.Second

// Run receives in rounds until ctx is cancelled (returns nil), a finite
// source ends (returns nil once every block is decoded), or the receiver is
// wedged (returns an error). Each round opens the source and closes it again:
//
//   - With SleepFor, a round ends once every configured meter has
//     reported, or after MaxListen; the receiver stays closed for SleepFor.
//   - With Watchdog, a round ends when no configured meter (any meter in
//     listen mode) was heard for Watchdog: the receiver is restarted.
//   - A source error ends the round; it is restarted after Backoff.
//
// Watchdog and source failures are retried forever, after the next Backoff
// step; a round in which a meter was heard starts the schedule again. A
// receiver that does not stop within StopTimeout of being told to is wedged
// (a C call that cannot be interrupted): Run returns an error at once.
//
// Readings are sent to out; when out is full the oldest queued reading is
// dropped, so a slow consumer never stalls the receiver. Run does not close
// out, which must be buffered.
func (p *Pipeline) Run(ctx context.Context, out chan meter.Reading) error {
	if cap(out) == 0 {
		return errors.New("pipeline: output channel must be buffered")
	}
	p.init()

	failures := 0
	for {
		res := p.round(ctx, out)
		switch {
		case res.fatal != nil:
			return res.fatal
		case res.done:
			return nil
		case res.heard:
			failures = 0
		}

		if res.err == nil { // sleep cycle
			if len(res.missing) == 0 {
				p.Logger.Info("all meters read, receiver closed", slog.Duration("sleep_for", p.SleepFor))
			} else {
				p.Logger.Warn("not every meter reported, receiver closed anyway",
					slog.Any("missing", res.missing), slog.Duration("listened", p.MaxListen),
					slog.Duration("sleep_for", p.SleepFor))
			}
			if !sleep(ctx, p.SleepFor) {
				return nil
			}
			continue
		}

		failures++
		if len(p.Backoff) == 0 {
			return res.err
		}
		delay := p.Backoff[min(failures, len(p.Backoff))-1]
		level := slog.LevelWarn
		if failures > len(p.Backoff) {
			level = slog.LevelError // still failing after the whole schedule
		}
		p.Logger.Log(ctx, level, "restarting receiver", slog.Any("reason", res.err),
			slog.Int("attempt", failures), slog.Duration("retry_in", delay))
		if !sleep(ctx, delay) {
			return nil
		}
	}
}

// roundResult says why a round ended.
type roundResult struct {
	done  bool  // ctx cancelled or finite source exhausted: stop
	fatal error // the receiver did not stop: stop with this error
	err   error // failure (source error or watchdog); nil with !done = sleep cycle
	heard bool  // a wanted meter was heard during the round

	missing []string // sleep cycle after MaxListen: meters not heard
}

// errQuiet is the watchdog's reason for a restart.
var errQuiet = errors.New("no meter heard")

// round opens the source and decodes until the round ends, then makes sure
// the source has stopped.
func (p *Pipeline) round(ctx context.Context, out chan meter.Reading) (res roundResult) {
	p.Decoder.Reset()
	p.lastCk = map[MeterKey][]byte{} // fresh unique state per round
	seen := map[MeterKey]bool{}

	tuning := p.Decoder.Tuning()
	if p.Tuning != nil {
		tuning = *p.Tuning
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	blocks := make(chan []byte, blockQueue)
	srcDone := make(chan error, 1)
	go func() { srcDone <- p.Source.Run(rctx, tuning, p.Decoder.BlockSize(), blocks) }()

	var maxListen <-chan time.Time
	if p.SleepFor > 0 && len(p.wanted) > 0 {
		t := time.NewTimer(p.MaxListen)
		defer t.Stop()
		maxListen = t.C
	}

	var watchdog <-chan time.Time
	var timer *time.Timer
	if p.Watchdog > 0 {
		timer = time.NewTimer(p.Watchdog)
		defer timer.Stop()
		watchdog = timer.C
	}

	decodeBlock := func(block []byte) (allSeen bool) {
		for _, msg := range p.Decoder.Decode(block) {
			key, wanted := p.handle(msg, out)
			if !wanted {
				continue
			}
			res.heard = true
			if timer != nil {
				timer.Reset(p.Watchdog)
			}
			seen[key] = true
		}
		return p.SleepFor > 0 && len(p.wanted) > 0 && len(seen) == len(p.wanted)
	}

	var srcErr error
	srcStopped := false
loop:
	for {
		select {
		case <-ctx.Done():
			res.done = true
			break loop
		case block := <-blocks:
			p.beat.samples += int64(len(block) / 2) // one I and one Q byte per sample
			allSeen := decodeBlock(block)
			p.heartbeat()
			if allSeen {
				break loop // sleep cycle
			}
		case <-maxListen:
			for _, k := range p.Meters {
				if !seen[k] {
					res.missing = append(res.missing, k.Protocol+":"+k.ID)
				}
			}
			break loop // sleep cycle
		case <-watchdog:
			res.err = fmt.Errorf("%w for %v", errQuiet, p.Watchdog)
			break loop
		case srcErr = <-srcDone:
			srcStopped = true
			// Decode what the source queued before it stopped: real samples,
			// whether it ended cleanly or failed.
			for drained := false; !drained; {
				select {
				case block := <-blocks:
					decodeBlock(block)
				default:
					drained = true
				}
			}
			if errors.Is(srcErr, sdr.ErrEndOfStream) {
				res.done = true
				return res
			}
			if srcErr == nil {
				srcErr = errors.New("receiver stopped unexpectedly")
			}
			res.err = srcErr
			break loop
		}
	}

	cancel()
	if !srcStopped {
		select {
		case err := <-srcDone:
			// The round already ended; an error while stopping is only noise.
			if err != nil {
				p.Logger.Debug("receiver stopped with an error", slog.Any("error", err))
			}
		case <-time.After(p.StopTimeout):
			res.fatal = fmt.Errorf("receiver did not stop within %v (wedged?)", p.StopTimeout)
		}
	}
	return res
}

// sleep waits for d, reporting false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (p *Pipeline) init() {
	if p.Logger == nil {
		p.Logger = slog.Default()
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	if p.MaxListen == 0 {
		p.MaxListen = DefaultMaxListen
	}
	if p.Backoff == nil {
		p.Backoff = DefaultBackoff
	}
	if p.StopTimeout == 0 {
		p.StopTimeout = DefaultStopTimeout
	}
	if p.Heartbeat == 0 {
		p.Heartbeat = DefaultHeartbeat
	}
	p.beat.reset(time.Now())
	p.lastCk = map[MeterKey][]byte{}
	p.wanted = map[MeterKey]struct{}{}
	for _, m := range p.Meters {
		p.wanted[m] = struct{}{}
	}
}

// handle converts, filters and emits one message. It reports the meter and
// whether it is a wanted one (before unique filtering: a suppressed repeat
// still proves the receiver hears the meter).
func (p *Pipeline) handle(msg decode.Message, out chan meter.Reading) (MeterKey, bool) {
	r, err := decode.ToReading(msg, p.Now())
	if errors.Is(err, decode.ErrNoMeterID) {
		return MeterKey{}, false
	}
	if err != nil {
		p.Logger.Warn("cannot convert message", slog.Any("error", err))
		return MeterKey{}, false
	}
	key := MeterKey{r.Protocol, r.MeterID}
	p.beat.packets++
	if len(p.wanted) > 0 {
		if _, ok := p.wanted[key]; !ok {
			p.beat.others[key] = struct{}{}
			return key, false
		}
	}
	p.beat.heard[key] = struct{}{}
	if p.Unique {
		if prev, ok := p.lastCk[key]; ok && bytes.Equal(prev, r.Checksum) {
			return key, true
		}
		p.lastCk[key] = r.Checksum
	}
	p.Logger.Debug("reading",
		slog.String("protocol", r.Protocol), slog.String("meter_id", r.MeterID),
		slog.Uint64("consumption", r.Consumption))
	p.emit(r, out)
	return key, true
}

// heartbeat logs and resets the counters once Heartbeat has passed. It runs
// on received blocks, so it only speaks while the receiver is open.
func (p *Pipeline) heartbeat() {
	if p.Heartbeat < 0 {
		return
	}
	now := time.Now()
	in := now.Sub(p.beat.since)
	if in < p.Heartbeat {
		return
	}
	attrs := []any{
		slog.Duration("in", in.Round(time.Second)), slog.Int64("samples", p.beat.samples),
		slog.Int("packets", p.beat.packets), slog.Int("meters_heard", len(p.beat.heard)),
	}
	if len(p.wanted) > 0 {
		attrs = append(attrs, slog.Int("meters_configured", len(p.wanted)),
			slog.Int("other_meters", len(p.beat.others)))
	}
	p.Logger.Info("receiver alive", attrs...)
	p.beat.reset(now)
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
