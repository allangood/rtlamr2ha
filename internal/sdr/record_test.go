package sdr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func ramp(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

// runAll runs src to completion and returns what reached the consumer.
func runAll(t *testing.T, src Source, tuning Tuning, bs int) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan []byte)
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, tuning, bs, out) }()
	var got []byte
	for {
		select {
		case b := <-out:
			got = append(got, b...)
		case err := <-errCh:
			return got, err
		}
	}
}

func TestRecorderCopiesStreamAndPassesItOn(t *testing.T) {
	data := ramp(1000)
	dir := t.TempDir()
	rec := &Recorder{
		Source: &FileSource{Path: writeTemp(t, data)},
		Path:   filepath.Join(dir, "cap.bin"),
		Limit:  1 << 20,
		Meta:   RecordingMeta{ChipLength: 72, Version: "test"},
	}
	tuning := Tuning{CenterFreq: 912600155, SampleRate: 2359296, AutoGain: true}

	got, err := runAll(t, rec, tuning, 100)
	if !errors.Is(err, ErrEndOfStream) {
		t.Fatalf("err = %v, want the inner source's ErrEndOfStream", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("consumer did not receive the stream unchanged")
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	recorded, err := os.ReadFile(rec.Path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(recorded, data) {
		t.Fatalf("recorded %d bytes, want the %d streamed", len(recorded), len(data))
	}

	var meta RecordingMeta
	b, err := os.ReadFile(rec.Path + ".json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.SampleRate != 2359296 || meta.CenterFreq != 912600155 || meta.ChipLength != 72 ||
		meta.Gain != "auto" || meta.Format != "uint8 IQ interleaved" || meta.Version != "test" ||
		meta.Started.IsZero() || meta.Bytes != 1000 {
		t.Errorf("metadata = %+v", meta)
	}
}

func TestRecorderStopsAtLimitButKeepsStreaming(t *testing.T) {
	data := ramp(1000)
	var doneCalls []int64
	rec := &Recorder{
		Source: &FileSource{Path: writeTemp(t, data)},
		Path:   filepath.Join(t.TempDir(), "cap.bin"),
		Limit:  250, // not a multiple of the block size
		OnDone: func(_ string, n int64) { doneCalls = append(doneCalls, n) },
	}
	got, _ := runAll(t, rec, Tuning{AutoGain: false, Gain: 197}, 100)
	if !bytes.Equal(got, data) {
		t.Fatal("stream to the consumer was cut by the recording limit")
	}
	if !rec.Done() {
		t.Error("Done() = false after reaching the limit")
	}
	if len(doneCalls) != 1 || doneCalls[0] != 250 {
		t.Errorf("OnDone calls = %v, want one with 250 bytes", doneCalls)
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	recorded, _ := os.ReadFile(rec.Path)
	if !bytes.Equal(recorded, data[:250]) {
		t.Fatalf("recorded %d bytes, want exactly the first 250", len(recorded))
	}
	var meta RecordingMeta
	b, _ := os.ReadFile(rec.Path + ".json")
	_ = json.Unmarshal(b, &meta)
	if meta.Gain != "19.7 dB" || meta.Bytes != 250 {
		t.Errorf("metadata = %+v", meta)
	}
}

func TestRecorderAppendsAcrossRuns(t *testing.T) {
	// The pipeline calls Run once per round (sleep cycle, restarts): the
	// recording continues in the same file until the limit.
	src := &FileSource{Path: writeTemp(t, ramp(300))}
	rec := &Recorder{Source: src, Path: filepath.Join(t.TempDir(), "cap.bin"), Limit: 500}
	for i := 0; i < 2; i++ {
		if _, err := runAll(t, rec, Tuning{}, 100); !errors.Is(err, ErrEndOfStream) {
			t.Fatal(err)
		}
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	recorded, _ := os.ReadFile(rec.Path)
	want := append(ramp(300), ramp(200)...)
	if !bytes.Equal(recorded, want) {
		t.Fatalf("recorded %d bytes, want 300 from run 1 and 200 from run 2", len(recorded))
	}
}

type errSource struct{ err error }

func (e errSource) Run(context.Context, Tuning, int, chan<- []byte) error { return e.err }

func TestRecorderPassesErrorsThrough(t *testing.T) {
	boom := errors.New("boom")
	rec := &Recorder{Source: errSource{boom}, Path: filepath.Join(t.TempDir(), "cap.bin"), Limit: 10}
	if _, err := runAll(t, rec, Tuning{}, 4); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	_ = rec.Close()
}

func TestRecorderStopsOnCancel(t *testing.T) {
	rec := &Recorder{Source: &FileSource{Path: writeTemp(t, make([]byte, 1<<20))},
		Path: filepath.Join(t.TempDir(), "cap.bin"), Limit: 1 << 30}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- rec.Run(ctx, Tuning{}, 64, make(chan []byte)) }() // never read
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("err = %v, want nil on cancel", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	_ = rec.Close()
}

func TestRecorderCannotCreateFile(t *testing.T) {
	rec := &Recorder{Source: &FileSource{Path: writeTemp(t, ramp(10))},
		Path: filepath.Join(t.TempDir(), "missing-dir", "cap.bin"), Limit: 10}
	if _, err := runAll(t, rec, Tuning{}, 4); err == nil || errors.Is(err, ErrEndOfStream) {
		t.Fatalf("err = %v, want a create error", err)
	}
}
