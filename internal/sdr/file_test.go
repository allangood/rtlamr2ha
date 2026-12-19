package sdr

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTemp(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "iq.bin")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func collect(t *testing.T, src Source, blockSize int) ([][]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out := make(chan []byte)
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, Tuning{}, blockSize, out) }()

	var blocks [][]byte
	for {
		select {
		case b := <-out:
			blocks = append(blocks, b)
		case err := <-errCh:
			return blocks, err
		}
	}
}

func TestFileSourceSendsBlocksThenEOF(t *testing.T) {
	data := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	src := &FileSource{Path: writeTemp(t, data)}

	blocks, err := collect(t, src, 4)
	if !errors.Is(err, ErrEndOfStream) {
		t.Fatalf("err = %v, want ErrEndOfStream", err)
	}

	want := [][]byte{{1, 2, 3, 4}, {5, 6, 7, 8}, {9, 10, Silence, Silence}}
	if len(blocks) != len(want) {
		t.Fatalf("got %d blocks, want %d", len(blocks), len(want))
	}
	for i := range want {
		if !bytes.Equal(blocks[i], want[i]) {
			t.Errorf("block %d = %v, want %v", i, blocks[i], want[i])
		}
	}
}

func TestFileSourcePadsWithSilence(t *testing.T) {
	data := []byte{1, 2, 3, 4}
	src := &FileSource{Path: writeTemp(t, data), PadBytes: 6}

	blocks, err := collect(t, src, 4)
	if !errors.Is(err, ErrEndOfStream) {
		t.Fatalf("err = %v", err)
	}
	// 4 data bytes + 6 padding = 10, rounded up to whole blocks.
	var all []byte
	for _, b := range blocks {
		all = append(all, b...)
	}
	want := []byte{1, 2, 3, 4, Silence, Silence, Silence, Silence, Silence, Silence, Silence, Silence}
	if !bytes.Equal(all, want) {
		t.Fatalf("stream = %v, want %v", all, want)
	}
}

func TestFileSourceStopsOnCancel(t *testing.T) {
	src := &FileSource{Path: writeTemp(t, make([]byte, 1<<16))}

	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan []byte) // never read: Run must not block forever
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, Tuning{}, 16, out) }()

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("err = %v, want nil on cancel", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestFileSourceMissingFile(t *testing.T) {
	src := &FileSource{Path: filepath.Join(t.TempDir(), "missing.bin")}
	_, err := collect(t, src, 4)
	if err == nil || errors.Is(err, ErrEndOfStream) {
		t.Fatalf("err = %v, want open error", err)
	}
}
