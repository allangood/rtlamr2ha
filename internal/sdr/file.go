package sdr

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
)

// Silence is the IQ byte value closest to zero amplitude. It is used to pad
// streams; it decodes to nothing.
const Silence byte = 127

// FileSource replays a raw IQ capture (unsigned 8-bit interleaved, as written
// by rtl_sdr or --record). The tuning is ignored: the file was recorded at a
// fixed sample rate, which the caller must match.
type FileSource struct {
	Path string

	// PadBytes of silence are sent after the file. The decoder only reports a
	// packet once it has seen a full packet length of samples after the
	// preamble, so a packet at the very end of a capture needs padding to be
	// decoded.
	PadBytes int
}

// Run implements Source.
func (f *FileSource) Run(ctx context.Context, _ Tuning, blockSize int, out chan<- []byte) error {
	file, err := os.Open(f.Path)
	if err != nil {
		return fmt.Errorf("open IQ file: %w", err)
	}
	defer file.Close()

	stream := io.MultiReader(bufio.NewReader(file), io.LimitReader(silenceReader{}, int64(f.PadBytes)))

	for {
		block := make([]byte, blockSize)
		n, err := io.ReadFull(stream, block)
		switch {
		case errors.Is(err, io.EOF):
			return ErrEndOfStream
		case errors.Is(err, io.ErrUnexpectedEOF):
			// Final partial block: complete it with silence.
			for i := n; i < blockSize; i++ {
				block[i] = Silence
			}
			if !Send(ctx, out, block) {
				return nil
			}
			return ErrEndOfStream
		case err != nil:
			return fmt.Errorf("read IQ file: %w", err)
		}
		if !Send(ctx, out, block) {
			return nil
		}
	}
}

type silenceReader struct{}

func (silenceReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = Silence
	}
	return len(p), nil
}
