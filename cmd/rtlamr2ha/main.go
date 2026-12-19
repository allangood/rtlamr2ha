// Command rtlamr2ha receives utility meter transmissions with an RTL-SDR and
// reports the readings.
//
// Current state: the receive pipeline only. Samples come from an IQ file
// (--replay) or a remote rtl_tcp (--rtltcp); readings are printed as JSON
// lines. Configuration files, MQTT/Home Assistant and direct USB access are
// not implemented yet (see CLAUDE.md).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/allangood/rtlamr2ha/internal/app"
	"github.com/allangood/rtlamr2ha/internal/decode"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
	"github.com/allangood/rtlamr2ha/internal/sdr/rtltcp"
)

// version is set at build time with -ldflags "-X main.version=YYYY.M.D".
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// meterFlags collects repeated --meter protocol:id flags.
type meterFlags []app.MeterKey

func (m *meterFlags) String() string { return fmt.Sprint(*m) }

func (m *meterFlags) Set(v string) error {
	proto, id, ok := strings.Cut(v, ":")
	if !ok || id == "" {
		return fmt.Errorf("want protocol:id, got %q", v)
	}
	*m = append(*m, app.MeterKey{Protocol: strings.ToLower(proto), ID: id})
	return nil
}

type options struct {
	replay      string
	rtltcp      string
	symbolLen   int
	meters      meterFlags
	unique      bool
	verbosity   string
	showVersion bool
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("rtlamr2ha", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.replay, "replay", "", "decode a raw IQ file instead of a receiver")
	fs.StringVar(&o.rtltcp, "rtltcp", "", "receive from a remote rtl_tcp at host:port")
	fs.IntVar(&o.symbolLen, "symbol-length", 72,
		"samples per chip, rtlamr's -symbollength (sample rate = 32768 x this)")
	fs.Var(&o.meters, "meter", "meter to report as protocol:id (repeatable); none = listen mode")
	fs.BoolVar(&o.unique, "unique", true, "suppress repeated identical messages")
	fs.StringVar(&o.verbosity, "verbosity", "info", "debug, info, warning, critical or none")
	fs.BoolVar(&o.showVersion, "version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	return o, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts, err := parseFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2
	}
	if opts.showVersion {
		_, _ = fmt.Fprintln(stdout, version)
		return 0
	}

	level, err := parseLevel(opts.verbosity)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))

	if err := serve(ctx, opts, logger, stdout); err != nil {
		logger.Error("stopped", slog.Any("error", err))
		return 1
	}
	return 0
}

func serve(ctx context.Context, opts options, logger *slog.Logger, stdout io.Writer) error {
	listen := len(opts.meters) == 0
	protocols := meter.ListenProtocols
	if !listen {
		protocols = nil
		for _, m := range opts.meters {
			if !slices.Contains(protocols, m.Protocol) {
				protocols = append(protocols, m.Protocol)
			}
		}
	}

	dec, err := decode.New(protocols, opts.symbolLen)
	if err != nil {
		return err
	}

	var src sdr.Source
	switch {
	case opts.replay != "" && opts.rtltcp != "":
		return errors.New("use either --replay or --rtltcp, not both")
	case opts.replay != "":
		src = &sdr.FileSource{Path: opts.replay, PadBytes: dec.FlushBytes()}
	case opts.rtltcp != "":
		src = &rtltcp.Source{Addr: opts.rtltcp}
	default:
		return errors.New("no sample source: use --replay FILE or --rtltcp HOST:PORT " +
			"(direct USB is not implemented yet)")
	}

	tuning := dec.Tuning()
	logger.Info("starting",
		slog.String("version", version),
		slog.Any("protocols", protocols),
		slog.Bool("listen_mode", listen),
		slog.Uint64("center_freq", uint64(tuning.CenterFreq)),
		slog.Uint64("sample_rate", uint64(tuning.SampleRate)))

	p := &app.Pipeline{Source: src, Decoder: dec, Meters: opts.meters, Unique: opts.unique, Logger: logger}

	readings := make(chan meter.Reading, 100)
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, readings)
		close(readings)
	}()

	seen := map[app.MeterKey]bool{}
	enc := json.NewEncoder(stdout)
	for r := range readings {
		if listen {
			key := app.MeterKey{Protocol: r.Protocol, ID: r.MeterID}
			if !seen[key] {
				seen[key] = true
				logger.Info("new meter", slog.String("meter_id", r.MeterID),
					slog.String("protocol", r.Protocol), slog.Uint64("consumption", r.Consumption))
			}
			continue
		}
		if err := enc.Encode(jsonReading(r)); err != nil {
			return err
		}
	}
	return <-done
}

type readingJSON struct {
	MeterID     string         `json:"meter_id"`
	Protocol    string         `json:"protocol"`
	Consumption uint64         `json:"consumption"`
	Time        string         `json:"time"`
	Attributes  map[string]any `json:"attributes"`
}

func jsonReading(r meter.Reading) readingJSON {
	return readingJSON{
		MeterID:     r.MeterID,
		Protocol:    r.Protocol,
		Consumption: r.Consumption,
		Time:        r.Time.Format(time.RFC3339),
		Attributes:  r.Attributes,
	}
}

// parseLevel maps rtlamr2mqtt's verbosity names to slog levels.
func parseLevel(v string) (slog.Level, error) {
	switch strings.ToLower(v) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warning", "warn":
		return slog.LevelWarn, nil
	case "critical", "error":
		return slog.LevelError, nil
	case "none":
		return slog.LevelError + 100, nil
	}
	return 0, fmt.Errorf("unknown verbosity %q (debug, info, warning, critical, none)", v)
}
