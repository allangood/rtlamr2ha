// Command rtlamr2ha receives utility meter transmissions with an RTL-SDR and
// reports the readings.
//
// Current state: configuration and the receive pipeline. Samples come from
// an IQ file (--replay); readings are printed as JSON lines. MQTT/Home
// Assistant publishing and direct USB access are not implemented yet (see
// CLAUDE.md).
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
	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/decode"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/sdr"
)

// version is set at build time with -ldflags "-X main.version=YYYY.M.D".
var version = "dev"

// symbolLength is rtlamr's default samples per chip. It is fixed: the
// sample rate (32768 x symbolLength) is not a user setting.
const symbolLength = 72

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr, config.Deps{})
	stop()
	os.Exit(code)
}

type options struct {
	configPath   string
	replay       string
	symbolLength int
	showVersion  bool
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("rtlamr2ha", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.configPath, "config", "",
		"config file (.json/.yaml); default: first of "+strings.Join(config.DefaultPaths, ", "))
	fs.StringVar(&o.replay, "replay", "", "decode a raw IQ file instead of a receiver (development)")
	fs.IntVar(&o.symbolLength, "symbol-length", symbolLength,
		"samples per chip of the --replay file (rtlamr -symbollength)")
	fs.BoolVar(&o.showVersion, "version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		// The flag package prints its own errors; this one is ours to print.
		err := fmt.Errorf("unexpected arguments: %v", fs.Args())
		_, _ = fmt.Fprintln(stderr, err)
		return o, err
	}
	return o, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, deps config.Deps) int {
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

	path := opts.configPath
	if path == "" {
		if path, err = config.Find(config.DefaultPaths); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 2
		}
	}
	cfg, err := config.Load(ctx, path, deps)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}

	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: logLevel(cfg.General.Verbosity)}))
	for _, w := range cfg.Warnings {
		logger.Warn(w)
	}
	logger.Info("configuration loaded", slog.String("file", path), slog.Any("config", cfg))

	if err := serve(ctx, cfg, opts, logger, stdout); err != nil {
		logger.Error("stopped", slog.Any("error", err))
		return 1
	}
	return 0
}

func serve(ctx context.Context, cfg *config.Config, opts options, logger *slog.Logger, stdout io.Writer) error {
	listen := cfg.General.ListenMode
	protocols := meter.ListenProtocols
	var meters []app.MeterKey
	if !listen {
		protocols = nil
		for _, m := range cfg.Meters {
			meters = append(meters, app.MeterKey{Protocol: m.Protocol, ID: m.ID})
			if !slices.Contains(protocols, m.Protocol) {
				protocols = append(protocols, m.Protocol)
			}
		}
	}

	dec, err := decode.New(protocols, opts.symbolLength)
	if err != nil {
		return err
	}
	tuning := dec.Tuning()
	if g := cfg.General.Gain; g != nil {
		tuning.AutoGain = false
		tuning.Gain = int32(*g * 10) // tenths of a dB
	}

	if opts.replay == "" {
		return errors.New("no sample source: direct USB is not implemented yet, use --replay FILE")
	}
	src := &sdr.FileSource{Path: opts.replay, PadBytes: dec.FlushBytes()}

	logger.Info("starting",
		slog.String("version", version),
		slog.Any("protocols", protocols),
		slog.Bool("listen_mode", listen),
		slog.Uint64("center_freq", uint64(tuning.CenterFreq)),
		slog.Uint64("sample_rate", uint64(tuning.SampleRate)),
		slog.Bool("auto_gain", tuning.AutoGain))

	p := &app.Pipeline{Source: src, Decoder: dec, Tuning: &tuning, Meters: meters, Unique: true, Logger: logger}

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

// logLevel maps a validated config verbosity to a slog level.
func logLevel(v string) slog.Level {
	switch v {
	case "debug":
		return slog.LevelDebug
	case "warning":
		return slog.LevelWarn
	case "critical":
		return slog.LevelError
	case "none":
		return slog.LevelError + 100
	}
	return slog.LevelInfo
}
