package app

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/decode"
	"github.com/allangood/rtlamr2ha/internal/iqsynth"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
)

const cl = 32 // chip length for scripted sources: small blocks, fast tests

// step is what one Source.Run call does.
type step func(ctx context.Context, bs int, out chan<- []byte) error

// scriptSource runs steps[i] on its i-th Run call (the last step repeats).
type scriptSource struct {
	steps []step

	mu     sync.Mutex
	starts []time.Time
	ends   []time.Time
}

func (s *scriptSource) Run(ctx context.Context, _ sdr.Tuning, bs int, out chan<- []byte) error {
	s.mu.Lock()
	i := len(s.starts)
	s.starts = append(s.starts, time.Now())
	st := s.steps[min(i, len(s.steps)-1)]
	s.mu.Unlock()

	err := st(ctx, bs, out)

	s.mu.Lock()
	s.ends = append(s.ends, time.Now())
	s.mu.Unlock()
	return err
}

func (s *scriptSource) runs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.starts)
}

func (s *scriptSource) times() (starts, ends []time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.starts...), append([]time.Time(nil), s.ends...)
}

// sendIQ streams iq as blocks, padded with silence so every packet is
// decoded. It reports false if ctx ended first.
func sendIQ(ctx context.Context, bs int, out chan<- []byte, iq []byte, flush int) bool {
	for i := 0; i < flush; i++ {
		iq = append(iq, sdr.Silence)
	}
	for len(iq)%bs != 0 {
		iq = append(iq, sdr.Silence)
	}
	for off := 0; off < len(iq); off += bs {
		if !sdr.Send(ctx, out, append([]byte(nil), iq[off:off+bs]...)) {
			return false
		}
	}
	return true
}

func silenceBlock(bs int) []byte {
	b := make([]byte, bs)
	for i := range b {
		b[i] = sdr.Silence
	}
	return b
}

// transmit: send SCM packets for the given meters, then keep streaming
// silence (a healthy, quiet receiver) until cancelled.
func transmit(flush int, ms ...iqsynth.SCM) step {
	c := iqsynth.NewCapture(cl, 1, 0)
	for _, m := range ms {
		c.Silence(5000)
		c.Chips(m.Chips())
	}
	iq := c.Bytes()
	return func(ctx context.Context, bs int, out chan<- []byte) error {
		if !sendIQ(ctx, bs, out, append([]byte(nil), iq...), flush) {
			return nil
		}
		return silence(ctx, bs, out)
	}
}

// silence streams empty air until cancelled: samples flow, nothing decodes.
func silence(ctx context.Context, bs int, out chan<- []byte) error {
	for {
		if !sdr.Send(ctx, out, silenceBlock(bs)) {
			return nil
		}
		select { // pace it like a receiver, roughly
		case <-ctx.Done():
			return nil
		case <-time.After(time.Millisecond):
		}
	}
}

func fail(err error) step {
	return func(context.Context, int, chan<- []byte) error { return err }
}

// stuck ignores cancellation, like a wedged USB read.
func stuck(release <-chan struct{}) step {
	return func(context.Context, int, chan<- []byte) error {
		<-release
		return nil
	}
}

func newSupervised(t *testing.T, src sdr.Source, meters ...MeterKey) *Pipeline {
	t.Helper()
	protocols := []string{meter.SCM}
	dec, err := decode.New(protocols, cl)
	if err != nil {
		t.Fatal(err)
	}
	return &Pipeline{
		Source: src, Decoder: dec, Meters: meters, Unique: true,
		Backoff:     []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond},
		StopTimeout: 500 * time.Millisecond,
	}
}

// collector runs a pipeline and gathers its readings.
type collector struct {
	out  chan meter.Reading
	done chan error
	stop context.CancelFunc

	mu   sync.Mutex
	got  []string
	cond *sync.Cond
}

func runCollect(t *testing.T, p *Pipeline) *collector {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	c := &collector{out: make(chan meter.Reading, 100), done: make(chan error, 1), stop: cancel}
	c.cond = sync.NewCond(&c.mu)
	go func() { c.done <- p.Run(ctx, c.out) }()
	go func() {
		for r := range c.out {
			c.mu.Lock()
			c.got = append(c.got, summary(r))
			c.cond.Broadcast()
			c.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-c.done:
			// Tests that expect an error read it via result(), which puts
			// it back; anything else must have stopped cleanly.
			_ = err
		case <-time.After(5 * time.Second):
			t.Error("pipeline did not stop")
		}
	})
	return c
}

func (c *collector) waitReadings(t *testing.T, n int) []string {
	t.Helper()
	timer := time.AfterFunc(10*time.Second, func() { c.mu.Lock(); c.cond.Broadcast(); c.mu.Unlock() })
	defer timer.Stop()
	deadline := time.Now().Add(10 * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.got) < n {
		if time.Now().After(deadline) {
			t.Fatalf("got %d readings %v, want %d", len(c.got), c.got, n)
		}
		c.cond.Wait()
	}
	return append([]string(nil), c.got...)
}

func (c *collector) result(t *testing.T) error {
	t.Helper()
	select {
	case err := <-c.done:
		c.done <- err
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not return")
		return nil
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func flushBytes(t *testing.T) int {
	dec, err := decode.New([]string{meter.SCM}, cl)
	if err != nil {
		t.Fatal(err)
	}
	return dec.FlushBytes()
}

var (
	meterA = iqsynth.SCM{ID: 111, Type: 7, Consumption: 10}
	meterB = iqsynth.SCM{ID: 222, Type: 7, Consumption: 20}
	keyA   = MeterKey{meter.SCM, "111"}
	keyB   = MeterKey{meter.SCM, "222"}
)

// ---- sleep cycle -------------------------------------------------------------

func TestSleepCycleClosesReceiverOnceAllMetersReported(t *testing.T) {
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA, meterB)}}
	p := newSupervised(t, src, keyA, keyB)
	p.SleepFor = 300 * time.Millisecond
	c := runCollect(t, p)

	// Round 1, then round 2 after the sleep: the receiver was reopened, and
	// the unchanged readings are reported again (the unique filter starts
	// fresh each round, as when rtlamr2mqtt restarted rtlamr).
	got := c.waitReadings(t, 4)
	if want := "scm:111=10,scm:222=20,scm:111=10,scm:222=20"; strings.Join(got, ",") != want {
		t.Fatalf("readings %v, want %s", got, want)
	}
	starts, ends := src.times()
	if len(ends) < 1 || len(starts) < 2 {
		t.Fatalf("source runs: starts %d ends %d", len(starts), len(ends))
	}
	if gap := starts[1].Sub(ends[0]); gap < 250*time.Millisecond {
		t.Errorf("receiver reopened %v after closing, want about sleep_for (300ms)", gap)
	}
}

func TestSleepCycleWaitsForEveryMeter(t *testing.T) {
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA)}} // B never transmits
	p := newSupervised(t, src, keyA, keyB)
	p.SleepFor = 50 * time.Millisecond
	c := runCollect(t, p)

	c.waitReadings(t, 1)
	time.Sleep(300 * time.Millisecond)
	if n := src.runs(); n != 1 {
		t.Fatalf("receiver reopened %d times before meter B reported", n-1)
	}
}

func TestSleepCycleStopsWaitingAfterMaxListen(t *testing.T) {
	// A meter that rarely transmits (or is out of range) must not keep the
	// receiver open forever (rtlamr2mqtt #445, #252).
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA)}} // B never transmits
	p := newSupervised(t, src, keyA, keyB)
	p.SleepFor = 50 * time.Millisecond
	p.MaxListen = 200 * time.Millisecond
	c := runCollect(t, p)

	got := c.waitReadings(t, 2) // round 1, then round 2 after the sleep
	if want := "scm:111=10,scm:111=10"; strings.Join(got, ",") != want {
		t.Fatalf("readings %v, want %s", got, want)
	}
	starts, ends := src.times()
	if open := ends[0].Sub(starts[0]); open < 180*time.Millisecond {
		t.Errorf("first round closed after %v, want about MaxListen (200ms)", open)
	}
	if gap := starts[1].Sub(ends[0]); gap < 40*time.Millisecond {
		t.Errorf("receiver reopened %v after closing, want about sleep_for (50ms)", gap)
	}
}

func TestCancelDuringSleep(t *testing.T) {
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	p.SleepFor = time.Hour
	c := runCollect(t, p)
	c.waitReadings(t, 1)
	waitFor(t, "receiver closed for sleep", func() bool { _, ends := src.times(); return len(ends) == 1 })

	c.stop()
	if err := c.result(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// ---- watchdog ----------------------------------------------------------------

func TestWatchdogRestartsQuietReceiver(t *testing.T) {
	f := flushBytes(t)
	// Samples flow but nothing decodes (a detuned or wedged receiver), then
	// after a restart the meter comes through.
	src := &scriptSource{steps: []step{silence, transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	p.Watchdog = 200 * time.Millisecond
	c := runCollect(t, p)

	c.waitReadings(t, 1)
	starts, _ := src.times()
	if gap := starts[1].Sub(starts[0]); gap < 180*time.Millisecond {
		t.Errorf("watchdog restarted after %v, want about 200ms", gap)
	}
}

func TestWatchdogIgnoresOtherMeters(t *testing.T) {
	f := flushBytes(t)
	other := iqsynth.SCM{ID: 999, Type: 7, Consumption: 1}
	// Only a neighbour's meter is heard: ours is silent, so restart.
	src := &scriptSource{steps: []step{transmit(f, other), transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	p.Watchdog = 200 * time.Millisecond
	c := runCollect(t, p)
	if got := c.waitReadings(t, 1); got[0] != "scm:111=10" {
		t.Fatalf("readings %v", got)
	}
	if src.runs() < 2 {
		t.Fatal("receiver was not restarted")
	}
}

func TestWatchdogCountsSuppressedRepeats(t *testing.T) {
	// A meter repeating an unchanged reading is suppressed by the unique
	// filter, but it proves the receiver works: no restart.
	f := flushBytes(t)
	repeat := func(ctx context.Context, bs int, out chan<- []byte) error {
		for {
			c := iqsynth.NewCapture(cl, 1, 0)
			c.Silence(5000)
			c.Chips(meterA.Chips())
			if !sendIQ(ctx, bs, out, c.Bytes(), f) {
				return nil
			}
		}
	}
	src := &scriptSource{steps: []step{repeat}}
	p := newSupervised(t, src, keyA)
	p.Watchdog = 300 * time.Millisecond
	c := runCollect(t, p)
	c.waitReadings(t, 1)
	time.Sleep(900 * time.Millisecond)
	if n := src.runs(); n != 1 {
		t.Fatalf("receiver restarted %d times although the meter kept transmitting", n-1)
	}
}

// ---- failures ------------------------------------------------------------------

func TestSourceErrorsAreRetriedWithBackoff(t *testing.T) {
	f := flushBytes(t)
	boom := errors.New("usb exploded")
	src := &scriptSource{steps: []step{fail(boom), fail(boom), transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	c := runCollect(t, p)

	c.waitReadings(t, 1)
	starts, ends := src.times()
	if len(starts) < 3 {
		t.Fatalf("runs: %d", len(starts))
	}
	// Backoff 10ms, then 20ms.
	if d := starts[1].Sub(ends[0]); d < 8*time.Millisecond {
		t.Errorf("first retry after %v, want >= 10ms", d)
	}
	if d := starts[2].Sub(ends[1]); d < 18*time.Millisecond {
		t.Errorf("second retry after %v, want >= 20ms", d)
	}
}

func TestKeepsRetryingAtTheLastBackoff(t *testing.T) {
	// Exiting would leave the add-on stopped for good once the Home
	// Assistant watchdog runs out of restarts (rtlamr2mqtt #441, #482), so a
	// failing receiver is retried forever, at the last backoff step.
	boom := errors.New("usb exploded")
	src := &scriptSource{steps: []step{fail(boom)}}
	p := newSupervised(t, src, keyA)
	c := runCollect(t, p)

	want := len(p.Backoff) + 3
	waitFor(t, "retries past the backoff schedule", func() bool { return src.runs() >= want })
	select {
	case err := <-c.done:
		t.Fatalf("Run gave up: %v", err)
	default:
	}
	starts, ends := src.times()
	last := p.Backoff[len(p.Backoff)-1]
	for i := len(p.Backoff); i < want-1; i++ {
		if d := starts[i+1].Sub(ends[i]); d < last-2*time.Millisecond {
			t.Errorf("retry %d after %v, want the last backoff step (%v)", i+1, d, last)
		}
	}
}

func TestNoBackoffReturnsTheError(t *testing.T) {
	boom := errors.New("usb exploded")
	src := &scriptSource{steps: []step{fail(boom)}}
	p := newSupervised(t, src, keyA)
	p.Backoff = []time.Duration{}
	c := runCollect(t, p)

	if err := c.result(t); !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want the source error", err)
	}
	if n := src.runs(); n != 1 {
		t.Errorf("%d attempts, want 1", n)
	}
}

func TestHealthyRoundResetsFailures(t *testing.T) {
	f := flushBytes(t)
	// Every round hears the meter, then fails: a working receiver with
	// occasional errors must never be given up on.
	flaky := func(ctx context.Context, bs int, out chan<- []byte) error {
		c := iqsynth.NewCapture(cl, 1, 0)
		c.Silence(5000)
		c.Chips(meterA.Chips())
		if !sendIQ(ctx, bs, out, c.Bytes(), f) {
			return nil
		}
		return errors.New("transient")
	}
	src := &scriptSource{steps: []step{flaky}}
	p := newSupervised(t, src, keyA)
	p.Unique = false
	c := runCollect(t, p)

	c.waitReadings(t, 2*len(p.Backoff)+2)
	select {
	case err := <-c.done:
		t.Fatalf("gave up: %v", err)
	default:
	}
}

func TestWatchdogKeepsRestartingQuietReceiver(t *testing.T) {
	src := &scriptSource{steps: []step{silence}}
	p := newSupervised(t, src, keyA)
	p.Watchdog = 20 * time.Millisecond
	c := runCollect(t, p)

	waitFor(t, "watchdog restarts past the backoff schedule", func() bool { return src.runs() >= len(p.Backoff)+3 })
	select {
	case err := <-c.done:
		t.Fatalf("Run gave up: %v", err)
	default:
	}
}

func TestStuckSourceIsFatal(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	src := &scriptSource{steps: []step{stuck(release)}}
	p := newSupervised(t, src, keyA)
	p.Watchdog = 50 * time.Millisecond
	c := runCollect(t, p)

	err := c.result(t)
	if err == nil || !strings.Contains(err.Error(), "did not stop") {
		t.Fatalf("Run = %v, want a stuck-receiver error", err)
	}
}
