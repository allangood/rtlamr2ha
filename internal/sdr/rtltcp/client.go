package rtltcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// ErrNoSamples means the server stopped sending samples for ReadTimeout. The
// connection is up but the dongle behind it is likely stuck.
var ErrNoSamples = errors.New("rtl_tcp sent no samples")

// Default timeouts.
const (
	DefaultDialTimeout = 10 * time.Second
	DefaultReadTimeout = 5 * time.Second // same as rtlamr
)

// Source streams samples from a remote rtl_tcp server.
type Source struct {
	Addr        string // host:port
	DialTimeout time.Duration
	ReadTimeout time.Duration // max wait for one block
}

var _ sdr.Source = (*Source)(nil)

// Run implements sdr.Source.
func (s *Source) Run(ctx context.Context, tuning sdr.Tuning, blockSize int, out chan<- []byte) error {
	dialTimeout := orDefault(s.DialTimeout, DefaultDialTimeout)
	readTimeout := orDefault(s.ReadTimeout, DefaultReadTimeout)

	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", s.Addr)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("connect to rtl_tcp %s: %w", s.Addr, err)
	}
	defer conn.Close()

	// A blocked Read does not watch ctx: close the connection to unblock it.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	err = s.stream(ctx, conn, tuning, blockSize, readTimeout, out)
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (s *Source) stream(ctx context.Context, conn net.Conn, tuning sdr.Tuning,
	blockSize int, readTimeout time.Duration, out chan<- []byte) error {
	if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
		return err
	}
	if _, err := ReadHeader(conn); err != nil {
		return err
	}

	for _, cmd := range tuningCommands(tuning) {
		if _, err := conn.Write(cmd.Encode()); err != nil {
			return fmt.Errorf("send rtl_tcp command 0x%02X: %w", cmd.ID, err)
		}
	}

	for {
		block := make([]byte, blockSize)
		if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			return err
		}
		if _, err := io.ReadFull(conn, block); err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return fmt.Errorf("%w for %v", ErrNoSamples, readTimeout)
			}
			return fmt.Errorf("read from rtl_tcp: %w", err)
		}
		if !sdr.Send(ctx, out, block) {
			return nil
		}
	}
}

// tuningCommands translates a Tuning to rtl_tcp commands.
func tuningCommands(t sdr.Tuning) []Command {
	cmds := []Command{
		{ID: CmdCenterFreq, Param: t.CenterFreq},
		{ID: CmdSampleRate, Param: t.SampleRate},
	}
	if t.AutoGain {
		cmds = append(cmds, Command{ID: CmdTunerGainMode, Param: 0})
	} else {
		cmds = append(cmds,
			Command{ID: CmdTunerGainMode, Param: 1},
			Command{ID: CmdTunerGain, Param: uint32(t.Gain)},
		)
	}
	if t.FreqCorrection != 0 {
		cmds = append(cmds, Command{ID: CmdFreqCorrection, Param: uint32(t.FreqCorrection)})
	}
	return cmds
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
