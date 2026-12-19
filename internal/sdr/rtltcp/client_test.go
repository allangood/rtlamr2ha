package rtltcp_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/sdr"
	"github.com/allangood/rtlamr2ha/internal/sdr/rtltcp"
	"github.com/allangood/rtlamr2ha/internal/sdr/rtltcp/rtltcptest"
)

func startServer(t *testing.T, s *rtltcptest.Server) {
	t.Helper()
	if err := s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
}

type result struct {
	blocks [][]byte
	err    error
}

// run starts src.Run and collects blocks until it returns or stop is closed
// (which cancels its context).
func run(src sdr.Source, tuning sdr.Tuning, blockSize int, stopAfter int) result {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	out := make(chan []byte)
	errCh := make(chan error, 1)
	go func() { errCh <- src.Run(ctx, tuning, blockSize, out) }()

	var res result
	for {
		select {
		case b := <-out:
			res.blocks = append(res.blocks, b)
			if stopAfter > 0 && len(res.blocks) == stopAfter {
				cancel()
			}
		case res.err = <-errCh:
			return res
		}
	}
}

func TestClientSendsTuningAndStreamsBlocks(t *testing.T) {
	samples := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	srv := &rtltcptest.Server{Samples: samples, Then: rtltcptest.Stall}
	startServer(t, srv)

	src := &rtltcp.Source{Addr: srv.Addr()}
	tuning := sdr.Tuning{CenterFreq: 912600155, SampleRate: 2359296, AutoGain: true, FreqCorrection: -3}
	res := run(src, tuning, 4, 2)

	if res.err != nil {
		t.Fatalf("err = %v, want nil after cancel", res.err)
	}
	if !bytes.Equal(bytes.Join(res.blocks, nil), samples) {
		t.Fatalf("blocks = %v, want %v", res.blocks, samples)
	}

	want := []rtltcp.Command{
		{ID: rtltcp.CmdCenterFreq, Param: 912600155},
		{ID: rtltcp.CmdSampleRate, Param: 2359296},
		{ID: rtltcp.CmdTunerGainMode, Param: 0},
		{ID: rtltcp.CmdFreqCorrection, Param: uint32(0xFFFFFFFD)}, // -3 as int32
	}
	if got := srv.WaitCommands(len(want)); !reflect.DeepEqual(got, want) {
		t.Fatalf("commands = %+v, want %+v", got, want)
	}
}

func TestClientManualGain(t *testing.T) {
	srv := &rtltcptest.Server{Samples: make([]byte, 4), Then: rtltcptest.Stall}
	startServer(t, srv)

	src := &rtltcp.Source{Addr: srv.Addr()}
	run(src, sdr.Tuning{CenterFreq: 1, SampleRate: 2, Gain: 197}, 4, 1)

	want := []rtltcp.Command{
		{ID: rtltcp.CmdCenterFreq, Param: 1},
		{ID: rtltcp.CmdSampleRate, Param: 2},
		{ID: rtltcp.CmdTunerGainMode, Param: 1},
		{ID: rtltcp.CmdTunerGain, Param: 197},
	}
	if got := srv.WaitCommands(len(want)); !reflect.DeepEqual(got, want) {
		t.Fatalf("commands = %+v, want %+v", got, want)
	}
}

func TestClientErrorWhenServerCloses(t *testing.T) {
	srv := &rtltcptest.Server{Samples: make([]byte, 8), Then: rtltcptest.Close}
	startServer(t, srv)

	res := run(&rtltcp.Source{Addr: srv.Addr()}, sdr.Tuning{}, 4, 0)
	if res.err == nil || errors.Is(res.err, sdr.ErrEndOfStream) {
		t.Fatalf("err = %v, want a connection error", res.err)
	}
	if len(res.blocks) != 2 {
		t.Fatalf("got %d blocks before close, want 2", len(res.blocks))
	}
}

func TestClientReadTimeout(t *testing.T) {
	srv := &rtltcptest.Server{Then: rtltcptest.Stall}
	startServer(t, srv)

	src := &rtltcp.Source{Addr: srv.Addr(), ReadTimeout: 100 * time.Millisecond}
	start := time.Now()
	res := run(src, sdr.Tuning{}, 4, 0)

	if !errors.Is(res.err, rtltcp.ErrNoSamples) {
		t.Fatalf("err = %v, want ErrNoSamples", res.err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("timeout took %v", elapsed)
	}
}

func TestClientRejectsNonRtlTcpServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		_, _ = c.Write([]byte("HTTP/1.1 400"))
		time.Sleep(time.Second)
		c.Close()
	}()

	res := run(&rtltcp.Source{Addr: ln.Addr().String()}, sdr.Tuning{}, 4, 0)
	if res.err == nil {
		t.Fatal("expected an error for a bad header")
	}
}

func TestClientDialFailure(t *testing.T) {
	// Grab a free port and close it so nothing listens there.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	res := run(&rtltcp.Source{Addr: addr, DialTimeout: time.Second}, sdr.Tuning{}, 4, 0)
	if res.err == nil {
		t.Fatal("expected a dial error")
	}
}

func TestClientCancelWhileBlockedOnRead(t *testing.T) {
	srv := &rtltcptest.Server{Then: rtltcptest.Stall}
	startServer(t, srv)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	src := &rtltcp.Source{Addr: srv.Addr(), ReadTimeout: time.Minute}
	go func() { errCh <- src.Run(ctx, sdr.Tuning{}, 4, make(chan []byte)) }()

	srv.WaitCommands(3) // connected and tuned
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
