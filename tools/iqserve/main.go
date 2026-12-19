// Command iqserve serves a raw IQ file over the rtl_tcp protocol, so the
// upstream rtlamr binary (which only reads from rtl_tcp) can decode our test
// captures and produce golden references. Test tooling only: rtlamr2ha itself
// has no rtl_tcp support.
//
//	iqserve -file testdata/iq/x.bin -listen 127.0.0.1:1234 &
//	rtlamr -server 127.0.0.1:1234 -format json -symbollength 72 ...
//
// The file is sent once, followed by -pad bytes of silence, then the
// connection is closed (or held open, or the file looped; see -then).
package main

import (
	"bytes"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/allangood/rtlamr2ha/internal/rtltcptest"
	"github.com/allangood/rtlamr2ha/internal/sdr"
)

func main() {
	file := flag.String("file", "", "raw IQ file (uint8 interleaved)")
	listen := flag.String("listen", "127.0.0.1:1234", "listen address")
	pad := flag.Int("pad", 1<<20, "bytes of silence sent after the file")
	then := flag.String("then", "close", "after the samples: close, stall or loop")
	flag.Parse()

	if err := run(*file, *listen, *pad, *then); err != nil {
		fmt.Fprintln(os.Stderr, "iqserve:", err)
		os.Exit(1)
	}
}

func run(file, listen string, pad int, then string) error {
	if file == "" {
		return fmt.Errorf("-file is required")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}

	srv := &rtltcptest.Server{Samples: append(data, bytes.Repeat([]byte{sdr.Silence}, pad)...)}
	switch then {
	case "close":
		srv.Then = rtltcptest.Close
	case "stall":
		srv.Then = rtltcptest.Stall
	case "loop":
		srv.Then = rtltcptest.Loop
	default:
		return fmt.Errorf("-then must be close, stall or loop, not %q", then)
	}

	if err := srv.Start(listen); err != nil {
		return err
	}
	slog.Info("serving", "file", file, "bytes", len(data), "addr", srv.Addr())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	return srv.Close()
}
