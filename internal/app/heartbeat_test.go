package app

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/iqsynth"
)

// logBuffer is a bytes.Buffer safe for a logger and a reader.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// beats returns the "receiver alive" lines logged so far.
func (l *logBuffer) beats() []string {
	var out []string
	for _, line := range strings.Split(l.String(), "\n") {
		if strings.Contains(line, `msg="receiver alive"`) {
			out = append(out, line)
		}
	}
	return out
}

func TestHeartbeatTellsOtherMetersFromOurs(t *testing.T) {
	// Only a neighbour's meter is in range: the heartbeat must show that
	// reception works but the configured meter is not heard (wrong ID).
	f := flushBytes(t)
	other := iqsynth.SCM{ID: 999, Type: 7, Consumption: 1}
	src := &scriptSource{steps: []step{transmit(f, other)}}
	p := newSupervised(t, src, keyA)
	var logs logBuffer
	p.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	p.Heartbeat = 50 * time.Millisecond
	runCollect(t, p)

	waitFor(t, "a heartbeat with a packet", func() bool {
		for _, b := range logs.beats() {
			if !strings.Contains(b, "packets=0") {
				return true
			}
		}
		return false
	})
	var beat string
	for _, b := range logs.beats() {
		if !strings.Contains(b, "packets=0") {
			beat = b
			break
		}
	}
	for _, want := range []string{"packets=1", "meters_heard=0", "meters_configured=1", "other_meters=1"} {
		if !strings.Contains(beat, want) {
			t.Errorf("heartbeat lacks %s: %s", want, beat)
		}
	}
	if strings.Contains(beat, "samples=0 ") {
		t.Errorf("heartbeat counts no samples: %s", beat)
	}
}

func TestHeartbeatCountsOurMeter(t *testing.T) {
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	var logs logBuffer
	p.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	p.Heartbeat = 50 * time.Millisecond
	c := runCollect(t, p)
	c.waitReadings(t, 1)
	waitFor(t, "a heartbeat with our meter", func() bool {
		for _, b := range logs.beats() {
			if strings.Contains(b, "meters_heard=1") && strings.Contains(b, "other_meters=0") {
				return true
			}
		}
		return false
	})
}

func TestHeartbeatResetsEachInterval(t *testing.T) {
	// After the packet, the receiver hears only silence: later heartbeats
	// report zero packets while samples keep flowing.
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	var logs logBuffer
	p.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	p.Heartbeat = 50 * time.Millisecond
	c := runCollect(t, p)
	c.waitReadings(t, 1)
	waitFor(t, "a quiet heartbeat after the reading", func() bool {
		beats := logs.beats()
		heard := false
		for _, b := range beats {
			if strings.Contains(b, "meters_heard=1") {
				heard = true
			} else if heard && strings.Contains(b, "packets=0") && strings.Contains(b, "meters_heard=0") {
				return !strings.Contains(b, "samples=0 ")
			}
		}
		return false
	})
}

func TestListenModeHeartbeat(t *testing.T) {
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA, meterB)}}
	p := newSupervised(t, src) // no meters: listen mode
	var logs logBuffer
	p.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	p.Heartbeat = 50 * time.Millisecond
	c := runCollect(t, p)
	c.waitReadings(t, 2)
	waitFor(t, "a heartbeat with both meters", func() bool {
		for _, b := range logs.beats() {
			if strings.Contains(b, "meters_heard=2") {
				if strings.Contains(b, "other_meters") || strings.Contains(b, "meters_configured") {
					t.Errorf("listen mode heartbeat has configured-meter fields: %s", b)
				}
				return true
			}
		}
		return false
	})
}

func TestNegativeHeartbeatIsOff(t *testing.T) {
	f := flushBytes(t)
	src := &scriptSource{steps: []step{transmit(f, meterA)}}
	p := newSupervised(t, src, keyA)
	var logs logBuffer
	p.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	p.Heartbeat = -1
	c := runCollect(t, p)
	c.waitReadings(t, 1)
	time.Sleep(100 * time.Millisecond)
	if b := logs.beats(); len(b) > 0 {
		t.Fatalf("heartbeat logged while off: %v", b)
	}
}
