// Command rtlamr2ha receives utility meter transmissions with an RTL-SDR and
// reports the readings.
//
// Samples come from the RTL-SDR dongle (general.device_id), or from an IQ
// file with --replay. Readings are published to MQTT for Home Assistant
// (with discovery), or only logged in listen mode. See CLAUDE.md.
package main

import (
	"context"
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

	"golang.org/x/sync/errgroup"

	"github.com/allangood/rtlamr2ha/internal/app"
	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/decode"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/mqtt"
	"github.com/allangood/rtlamr2ha/internal/sdr"
	"github.com/allangood/rtlamr2ha/internal/sdr/usb"
)

// version is set at build time with -ldflags "-X main.version=YYYY.M.D".
var version = "dev"

// symbolLength is rtlamr's default samples per chip. It is fixed: the
// sample rate (32768 x symbolLength) is not a user setting.
const symbolLength = 72

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr, env{})
	stop()
	os.Exit(code)
}

type options struct {
	configPath    string
	replay        string
	symbolLength  int
	record        string
	recordSeconds int
	showVersion   bool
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
	fs.StringVar(&o.record, "record", "",
		"also save the raw samples to this file (+ .json metadata), for bug reports and new meters")
	fs.IntVar(&o.recordSeconds, "record-seconds", 60,
		"seconds of samples to save with --record (about 4.7 MB per second)")
	fs.BoolVar(&o.showVersion, "version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if o.recordSeconds <= 0 {
		err := fmt.Errorf("--record-seconds must be at least 1, got %d", o.recordSeconds)
		_, _ = fmt.Fprintln(stderr, err)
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

// env is what run depends on outside its arguments; tests replace it.
type env struct {
	Config config.Deps

	// Waiting for the dongle: ListDevices (nil: usb.ListDevices) is polled
	// every USBPoll (0: 2 s), and an error is logged every USBRemind (0: 30 s)
	// while it is missing.
	ListDevices func() ([]usb.DeviceInfo, error)
	USBPoll     time.Duration
	USBRemind   time.Duration
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, e env) int {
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
	cfg, err := config.Load(ctx, path, e.Config)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}

	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: logLevel(cfg.General.Verbosity)}))
	for _, w := range cfg.Warnings {
		logger.Warn(w)
	}
	logger.Info("configuration loaded", slog.String("file", path), slog.Any("config", cfg))
	if !cfg.General.ListenMode {
		if err := cfg.MQTT.Discover(ctx, e.Config, logger); err != nil {
			return 0 // only ends when interrupted
		}
	}

	if err := serve(ctx, cfg, opts, logger, e); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			logger.Info("stopped") // interrupted (SIGINT/SIGTERM): a normal shutdown
			return 0
		}
		logger.Error("stopped", slog.Any("error", err))
		return 1
	}
	return 0
}

func serve(ctx context.Context, cfg *config.Config, opts options, logger *slog.Logger, e env) error {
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

	var src sdr.Source
	if opts.replay != "" {
		src = &sdr.FileSource{Path: opts.replay, PadBytes: dec.FlushBytes()}
	} else {
		if err := waitForDongle(ctx, cfg.General.DeviceID, e, logger); err != nil {
			return err
		}
		src = &usb.Source{DeviceIndex: cfg.General.DeviceID, Logger: logger}
	}

	if opts.record != "" {
		rec := &sdr.Recorder{
			Source: src,
			Path:   opts.record,
			Limit:  int64(opts.recordSeconds) * int64(tuning.SampleRate) * 2, // 2 bytes per sample
			Meta:   sdr.RecordingMeta{ChipLength: opts.symbolLength, Version: version},
			OnDone: func(path string, n int64) {
				logger.Info("recording saved", slog.String("file", path), slog.Int64("bytes", n))
			},
		}
		defer func() {
			done := rec.Done()
			if err := rec.Close(); err != nil {
				logger.Error("cannot save recording", slog.String("file", opts.record), slog.Any("error", err))
			} else if !done {
				logger.Info("recording saved (stopped before --record-seconds)", slog.String("file", opts.record))
			}
		}()
		logger.Info("recording samples", slog.String("file", opts.record),
			slog.Int("seconds", opts.recordSeconds))
		src = rec
	}

	logger.Info("starting",
		slog.String("version", version),
		slog.Any("protocols", protocols),
		slog.Bool("listen_mode", listen),
		slog.Uint64("center_freq", uint64(tuning.CenterFreq)),
		slog.Uint64("sample_rate", uint64(tuning.SampleRate)),
		slog.Bool("auto_gain", tuning.AutoGain))

	p := &app.Pipeline{
		Source: src, Decoder: dec, Tuning: &tuning, Meters: meters, Unique: true, Logger: logger,
		SleepFor: cfg.General.SleepFor, // 0 in listen mode (config)
		Watchdog: cfg.General.WatchdogTimeout,
	}
	readings := make(chan meter.Reading, 100)

	if listen {
		return listenMode(ctx, p, readings, logger)
	}

	popts := mqtt.Options{Config: cfg.MQTT, Meters: cfg.Meters, Version: version, Logger: logger}
	if lookup := cfg.MQTT.SupervisorLookup(e.Config); lookup != nil {
		popts.Lookup = func(ctx context.Context) (mqtt.Broker, error) {
			svc, err := lookup(ctx)
			return mqtt.Broker{Host: svc.Host, Port: svc.Port, User: svc.Username, Password: svc.Password, TLS: svc.SSL}, err
		}
	}
	pub, err := mqtt.New(popts)
	if err != nil {
		return err
	}
	// The pipeline closes readings when its source ends (a replayed file);
	// the publisher then publishes what is queued, goes offline and returns.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		defer close(readings)
		return p.Run(gctx, readings)
	})
	g.Go(func() error { return pub.Run(gctx, readings) })
	return g.Wait()
}

// listenMode logs each meter in range once, to help users find their IDs.
// Nothing is published.
func listenMode(ctx context.Context, p *app.Pipeline, readings chan meter.Reading, logger *slog.Logger) error {
	done := make(chan error, 1)
	go func() {
		done <- p.Run(ctx, readings)
		close(readings)
	}()
	seen := map[app.MeterKey]bool{}
	for r := range readings {
		key := app.MeterKey{Protocol: r.Protocol, ID: r.MeterID}
		if !seen[key] {
			seen[key] = true
			logger.Info("new meter", slog.String("meter_id", r.MeterID),
				slog.String("protocol", r.Protocol), slog.Uint64("consumption", r.Consumption))
		}
	}
	return <-done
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

// waitForDongle logs the dongles present and waits for device_id to
// appear. It waits for as long as it takes, logging an error every
// e.USBRemind: exiting would leave the add-on stopped for good once the
// Home Assistant watchdog runs out of restarts (rtlamr2mqtt #441), while
// waiting recovers as soon as the dongle is plugged in.
func waitForDongle(ctx context.Context, index int, e env, logger *slog.Logger) error {
	list, poll, remind := e.ListDevices, e.USBPoll, e.USBRemind
	if list == nil {
		list = usb.ListDevices
	}
	if poll == 0 {
		poll = 2 * time.Second
	}
	if remind == 0 {
		remind = 30 * time.Second
	}
	start := time.Now()
	var nextLog time.Time
	for {
		devices, err := list()
		if err != nil {
			return err // no USB support in this build
		}
		if len(devices) > index {
			for _, d := range devices {
				logger.Info("RTL-SDR found", slog.Int("device_id", d.Index), slog.String("name", d.Name),
					slog.String("manufacturer", d.Manufacturer), slog.String("product", d.Product),
					slog.String("serial", d.Serial), slog.Bool("selected", d.Index == index))
			}
			return nil
		}
		if now := time.Now(); !now.Before(nextLog) {
			reason := usb.ErrNoDevice.Error()
			if len(devices) > 0 {
				reason = fmt.Sprintf("device_id %d not found: %d dongle(s) present (device_id counts from 0)",
					index, len(devices))
			}
			level := slog.LevelWarn
			if !nextLog.IsZero() {
				level = slog.LevelError
			}
			logger.Log(ctx, level, "waiting for the RTL-SDR dongle", slog.String("reason", reason),
				slog.Duration("waited", now.Sub(start).Round(time.Second)))
			nextLog = now.Add(remind)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}
