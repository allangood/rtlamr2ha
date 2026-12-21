// Package config loads rtlamr2ha's configuration. The format is
// rtlamr2mqtt's (general / mqtt / meters), so existing add-on options and
// standalone YAML files load unchanged. Obsolete rtlamr2mqtt keys are
// tolerated with a warning, never fatal.
package config

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	yaml "go.yaml.in/yaml/v3"

	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/supervisor"
)

// DefaultPaths are searched, in order, when no config file is given: the
// add-on options written by the Supervisor, then standalone locations.
var DefaultPaths = []string{
	"/data/options.json",
	"/etc/rtlamr2ha.yaml",
	"/etc/rtlamr2mqtt.yaml", // eases migration from rtlamr2mqtt
}

// Config is the validated configuration.
type Config struct {
	General General
	MQTT    MQTT
	Meters  []Meter

	// Warnings about ignored keys, to be logged by the caller.
	Warnings []string
}

// General holds receiver behavior settings.
type General struct {
	SleepFor        time.Duration // pause between reading rounds; 0 = read continuously
	WatchdogTimeout time.Duration // 0 = disabled
	Verbosity       string        // debug, info, warning, critical or none
	DeviceID        int           // dongle index, as enumerated by librtlsdr
	Gain            *float64      // dB; nil = automatic gain
	ListenMode      bool
}

// MQTT holds broker and topic settings.
type MQTT struct {
	Host                 string
	Port                 int
	User                 string
	Password             string
	TLSEnabled           bool
	TLSInsecure          bool
	TLSCA                string
	TLSCert              string
	TLSKeyfile           string
	HAAutodiscoveryTopic string
	HAStatusTopic        string
	BaseTopic            string
	DiscoveryInterval    time.Duration // 0 = no periodic re-discovery

	// FromSupervisor: no host is configured, so the broker comes from the
	// Home Assistant Supervisor. Load does not ask (the Supervisor or the
	// Mosquitto add-on may not be up yet at boot); Discover does.
	FromSupervisor bool
}

// LogValue keeps the password out of logs.
func (m MQTT) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("host", m.Host),
		slog.Bool("from_supervisor", m.FromSupervisor),
		slog.Int("port", m.Port),
		slog.String("user", m.User),
		slog.Bool("password_set", m.Password != ""),
		slog.Bool("tls", m.TLSEnabled),
		slog.String("base_topic", m.BaseTopic),
	)
}

// LogValue summarizes the configuration without secrets.
func (c *Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("mqtt", c.MQTT),
		slog.Bool("listen_mode", c.General.ListenMode),
		slog.Duration("sleep_for", c.General.SleepFor),
		slog.Int("device_id", c.General.DeviceID),
		slog.Int("meters", len(c.Meters)),
	)
}

// Meter is one configured meter. Optional Home Assistant fields are empty
// (strings) or nil (pointers) when not set, so discovery can omit them.
type Meter struct {
	ID                string // decimal, normalized (no leading zeros)
	Protocol          string // meter.Protocols name
	Name              string
	Format            string
	UnitOfMeasurement string
	Icon              string
	DeviceClass       string
	StateClass        string
	ExpireAfter       *time.Duration
	ForceUpdate       *bool
	Manufacturer      string
	Model             string
}

// Deps are the environment Load and Discover depend on; zero values use the
// real ones.
type Deps struct {
	Getenv     func(string) string
	Supervisor func(context.Context) (supervisor.MQTTService, error)
	// SupervisorRetry is the wait between failed broker lookups.
	// nil = DefaultSupervisorRetry; the last step repeats.
	SupervisorRetry []time.Duration
}

// DefaultSupervisorRetry is the wait between failed Supervisor broker
// lookups: Discover keeps asking every 30 s for as long as it takes.
var DefaultSupervisorRetry = []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second}

// Find returns the first readable file among paths.
func Find(paths []string) (string, error) {
	for _, p := range paths {
		if f, err := os.Open(p); err == nil {
			_ = f.Close()
			return p, nil
		}
	}
	return "", fmt.Errorf("no config file found (looked in %s)", strings.Join(paths, ", "))
}

// Load reads, defaults and validates the config file at path (.json, .yaml
// or .yml). Every problem found is reported in the returned error.
func Load(_ context.Context, path string, deps Deps) (*Config, error) {
	raw, err := readFile(path)
	if err != nil {
		return nil, err
	}
	if deps.Getenv == nil {
		deps.Getenv = os.Getenv
	}

	p := &parser{}
	cfg := p.config(raw)

	// Listen mode only logs, so it needs no broker.
	if !p.failed() && !cfg.General.ListenMode {
		p.resolveBroker(&cfg.MQTT, deps)
	}
	if p.failed() {
		return nil, fmt.Errorf("invalid configuration %s:\n  - %s", path, strings.Join(p.errs, "\n  - "))
	}
	cfg.Warnings = p.warnings
	return cfg, nil
}

func readFile(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("config file %s is empty", path)
	}

	var raw map[string]any
	switch strings.ToLower(filepath.Ext(path)) {
	case ".json":
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		err = dec.Decode(&raw)
	case ".yaml", ".yml":
		err = yaml.Unmarshal(data, &raw)
	default:
		return nil, fmt.Errorf("config file %s: unsupported format (use .json, .yaml or .yml)", path)
	}
	if err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if raw == nil {
		return nil, fmt.Errorf("config file %s has no settings", path)
	}
	return raw, nil
}

// parser converts the raw document, collecting errors and warnings.
type parser struct {
	errs     []string
	warnings []string
}

func (p *parser) errorf(format string, args ...any) {
	p.errs = append(p.errs, fmt.Sprintf(format, args...))
}

func (p *parser) warnf(format string, args ...any) {
	p.warnings = append(p.warnings, fmt.Sprintf(format, args...))
}

func (p *parser) failed() bool { return len(p.errs) > 0 }

var (
	topKeys     = []string{"general", "mqtt", "meters", "custom_parameters"}
	generalKeys = []string{"sleep_for", "watchdog_timeout", "verbosity", "device_id", "gain",
		"listen_mode", "rtltcp_host"}
	mqttKeys = []string{"host", "port", "user", "password", "tls_enabled", "tls_insecure", "tls_ca",
		"tls_cert", "tls_keyfile", "ha_autodiscovery_topic", "ha_status_topic", "base_topic",
		"discovery_interval"}
	meterKeys = []string{"id", "protocol", "name", "format", "unit_of_measurement", "icon",
		"device_class", "state_class", "expire_after", "force_update", "manufacturer", "model"}

	verbosities  = map[string]string{"debug": "debug", "info": "info", "warning": "warning", "warn": "warning", "critical": "critical", "error": "critical", "none": "none"}
	stateClasses = []string{"measurement", "total", "total_increasing"}
)

func (p *parser) config(raw map[string]any) *Config {
	p.unknownKeys("", raw, topKeys)

	if cp, ok := raw["custom_parameters"]; ok && !isEmpty(cp) {
		p.warnf("custom_parameters is obsolete and ignored: radio settings are derived from the " +
			"configured meters (use general.gain and general.device_id for the dongle)")
	}

	cfg := &Config{}
	cfg.General = p.general(p.section(raw, "general"))
	cfg.MQTT = p.mqtt(p.section(raw, "mqtt"))
	cfg.Meters = p.meters(raw["meters"])

	if len(cfg.Meters) == 0 && !cfg.General.ListenMode && !p.failed() {
		p.errorf("no meters configured: add at least one meter, or enable general.listen_mode to discover meter IDs")
	}
	if cfg.General.ListenMode {
		cfg.General.SleepFor = 0
	}
	return cfg
}

func (p *parser) general(m map[string]any) General {
	p.unknownKeys("general.", m, generalKeys)
	if v, ok := m["rtltcp_host"]; ok && !isEmpty(v) {
		p.warnf("general.rtltcp_host is obsolete and ignored: rtlamr2ha opens the dongle directly")
	}

	g := General{
		SleepFor:        p.seconds(m, "general.", "sleep_for", 0),
		WatchdogTimeout: p.seconds(m, "general.", "watchdog_timeout", 0),
		DeviceID:        p.deviceID(m),
		ListenMode:      p.bool(m, "general.", "listen_mode", false),
	}
	// Old rtlamr2mqtt releases took "bus:device" (e.g. "003:007"), which also
	// changed whenever the dongle was re-enumerated (rtlamr2mqtt #414, #282).
	if v, ok := m["device_id"].(string); ok && strings.Contains(v, ":") {
		p.warnf("general.device_id: %q is an old bus:device value and is ignored; using the first "+
			"dongle (set device_id to the dongle index, counting from 0)", v)
		g.DeviceID = 0
	} else if g.DeviceID < 0 {
		p.errorf("general.device_id: must be 0 or more (the dongle index), got %d", g.DeviceID)
	}

	v := strings.ToLower(p.string(m, "general.", "verbosity", "info"))
	if canon, ok := verbosities[v]; ok {
		g.Verbosity = canon
	} else {
		p.errorf("general.verbosity: %q is not one of debug, info, warning, critical, none", v)
	}

	if _, ok := m["gain"]; ok && m["gain"] != nil {
		gain := p.float(m, "general.", "gain")
		if gain < 0 || gain > 50 {
			p.errorf("general.gain: %g dB is out of range (0 to 50; omit it for automatic gain)", gain)
		}
		g.Gain = &gain
	}
	return g
}

func (p *parser) mqtt(m map[string]any) MQTT {
	p.unknownKeys("mqtt.", m, mqttKeys)
	c := MQTT{
		Host:                 p.string(m, "mqtt.", "host", ""),
		Port:                 p.int(m, "mqtt.", "port", 1883),
		User:                 p.string(m, "mqtt.", "user", ""),
		Password:             p.string(m, "mqtt.", "password", ""),
		TLSEnabled:           p.bool(m, "mqtt.", "tls_enabled", false),
		TLSInsecure:          p.bool(m, "mqtt.", "tls_insecure", false),
		TLSCA:                p.string(m, "mqtt.", "tls_ca", ""),
		TLSCert:              p.string(m, "mqtt.", "tls_cert", ""),
		TLSKeyfile:           p.string(m, "mqtt.", "tls_keyfile", ""),
		HAAutodiscoveryTopic: p.string(m, "mqtt.", "ha_autodiscovery_topic", "homeassistant"),
		HAStatusTopic:        p.string(m, "mqtt.", "ha_status_topic", "homeassistant/status"),
		BaseTopic:            p.string(m, "mqtt.", "base_topic", "rtlamr"),
		DiscoveryInterval:    p.seconds(m, "mqtt.", "discovery_interval", 300),
	}
	if c.Port < 1 || c.Port > 65535 {
		p.errorf("mqtt.port: %d is not a valid port", c.Port)
	}
	for key, topic := range map[string]string{"base_topic": c.BaseTopic,
		"ha_autodiscovery_topic": c.HAAutodiscoveryTopic, "ha_status_topic": c.HAStatusTopic} {
		if topic == "" || strings.ContainsAny(topic, "+#") {
			p.errorf("mqtt.%s: %q is not a valid topic", key, topic)
		}
	}
	if c.TLSEnabled {
		for key, path := range map[string]string{"tls_ca": c.TLSCA, "tls_cert": c.TLSCert, "tls_keyfile": c.TLSKeyfile} {
			if path == "" {
				continue
			}
			if _, err := os.Stat(path); err != nil {
				p.errorf("mqtt.%s: %v", key, err)
			}
		}
		if (c.TLSCert == "") != (c.TLSKeyfile == "") {
			p.errorf("mqtt.tls_cert and mqtt.tls_keyfile: set both or neither")
		}
	}
	return c
}

// resolveBroker checks that a broker is configured, or can come from the
// Supervisor (see Discover).
func (p *parser) resolveBroker(c *MQTT, deps Deps) {
	if c.Host != "" {
		return
	}
	if deps.Getenv(supervisor.TokenEnv) == "" {
		p.errorf("mqtt.host: required (no Home Assistant Supervisor to ask for the broker)")
		return
	}
	c.FromSupervisor = true
}

// SupervisorLookup returns the Supervisor's broker lookup when the broker
// comes from the Supervisor (FromSupervisor), nil otherwise. The publisher
// asks it again before reconnecting: a reinstalled Mosquitto add-on has a
// new password.
func (c *MQTT) SupervisorLookup(deps Deps) func(context.Context) (supervisor.MQTTService, error) {
	if !c.FromSupervisor {
		return nil
	}
	if deps.Supervisor != nil {
		return deps.Supervisor
	}
	getenv := deps.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	return (&supervisor.Client{Token: getenv(supervisor.TokenEnv)}).MQTT
}

// Discover gets the broker from the Home Assistant Supervisor when
// FromSupervisor is set. It retries until it succeeds or ctx ends, logging
// why each attempt failed. It never gives up: at boot the Supervisor or the
// Mosquitto add-on may come up after this add-on, and exiting instead would
// leave the add-on stopped for good once the Supervisor's watchdog runs out
// of restarts (rtlamr2mqtt #482, home-assistant/supervisor#7190).
func (c *MQTT) Discover(ctx context.Context, deps Deps, logger *slog.Logger) error {
	if !c.FromSupervisor || c.Host != "" {
		return nil
	}
	lookup := c.SupervisorLookup(deps)
	retry := deps.SupervisorRetry
	if retry == nil {
		retry = DefaultSupervisorRetry
	}
	for attempt := 1; ; attempt++ {
		svc, err := lookup(ctx)
		if err == nil {
			c.Host, c.Port, c.User, c.Password, c.TLSEnabled = svc.Host, svc.Port, svc.Username, svc.Password, svc.SSL
			logger.Info("MQTT broker from the Supervisor", slog.String("host", c.Host), slog.Int("port", c.Port),
				slog.Bool("tls", c.TLSEnabled))
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		delay := retry[min(attempt, len(retry))-1]
		level := slog.LevelWarn
		if attempt > len(retry) {
			level = slog.LevelError
		}
		logger.Log(ctx, level, "cannot get the MQTT broker from the Supervisor (is the Mosquitto add-on installed and started?)",
			slog.String("error", err.Error()), slog.Int("attempt", attempt), slog.Duration("retry_in", delay))
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (p *parser) meters(v any) []Meter {
	if v == nil {
		return nil
	}
	list, ok := v.([]any)
	if !ok {
		p.errorf("meters: must be a list of meters")
		return nil
	}

	// MQTT topics and Home Assistant unique_ids are keyed by meter ID alone
	// (rtlamr2mqtt compatibility), so an ID may appear only once, even under
	// different protocols.
	seen := map[string]int{}
	var meters []Meter
	for i, item := range list {
		path := fmt.Sprintf("meters[%d].", i)
		m, ok := item.(map[string]any)
		if !ok {
			p.errorf("%s: must be a mapping of meter settings", strings.TrimSuffix(path, "."))
			continue
		}
		p.unknownKeys(path, m, meterKeys)

		mt := Meter{
			ID:                p.meterID(m, path),
			Protocol:          strings.ToLower(p.string(m, path, "protocol", "")),
			Name:              p.string(m, path, "name", "Unknown Meter"),
			Format:            p.string(m, path, "format", ""),
			UnitOfMeasurement: p.string(m, path, "unit_of_measurement", ""),
			Icon:              p.string(m, path, "icon", ""),
			DeviceClass:       p.string(m, path, "device_class", ""),
			StateClass:        p.string(m, path, "state_class", "total_increasing"),
			Manufacturer:      p.string(m, path, "manufacturer", ""),
			Model:             p.string(m, path, "model", ""),
		}
		switch {
		case mt.Protocol == "":
			p.errorf("%sprotocol: required (one of %s)", path, strings.Join(meter.Protocols, ", "))
		case !slices.Contains(meter.Protocols, mt.Protocol):
			p.errorf("%sprotocol: %q is not one of %s", path, mt.Protocol, strings.Join(meter.Protocols, ", "))
		}
		if !slices.Contains(stateClasses, mt.StateClass) {
			p.errorf("%sstate_class: %q is not one of %s", path, mt.StateClass, strings.Join(stateClasses, ", "))
		}
		if mt.Format != "" && !strings.Contains(mt.Format, "#") {
			p.errorf("%sformat: %q has no '#' digit placeholders", path, mt.Format)
		}
		if v, ok := m["expire_after"]; ok && v != nil {
			d := p.seconds(m, path, "expire_after", 0)
			mt.ExpireAfter = &d
		}
		if v, ok := m["force_update"]; ok && v != nil {
			b := p.bool(m, path, "force_update", false)
			mt.ForceUpdate = &b
		}

		if mt.ID != "" {
			if first, dup := seen[mt.ID]; dup {
				p.errorf("%s: meter ID %s is already used by meters[%d]; each ID can be configured once",
					strings.TrimSuffix(path, "."), mt.ID, first)
			} else {
				seen[mt.ID] = i
			}
		}
		meters = append(meters, mt)
	}
	return meters
}

// meterID accepts a number or a numeric string and normalizes it.
func (p *parser) meterID(m map[string]any, path string) string {
	v, ok := m["id"]
	if !ok || v == nil {
		p.errorf("%sid: required", path)
		return ""
	}
	n, ok := toInt64(v)
	if !ok {
		p.errorf("%sid: %v is not a meter ID (a whole number)", path, v)
		return ""
	}
	if n <= 0 || n > math.MaxUint32 {
		p.errorf("%sid: %d is out of range (1 to %d)", path, n, uint32(math.MaxUint32))
		return ""
	}
	return strconv.FormatInt(n, 10)
}

// section returns a mapping-valued key, or an empty map when absent.
func (p *parser) section(raw map[string]any, key string) map[string]any {
	v, ok := raw[key]
	if !ok || v == nil {
		return map[string]any{}
	}
	m, ok := v.(map[string]any)
	if !ok {
		p.errorf("%s: must be a mapping of settings", key)
		return map[string]any{}
	}
	return m
}

func (p *parser) unknownKeys(path string, m map[string]any, known []string) {
	var unknown []string
	for k := range m {
		if !slices.Contains(known, k) {
			unknown = append(unknown, path+k)
		}
	}
	slices.Sort(unknown)
	for _, k := range unknown {
		p.warnf("%s is not a known setting and is ignored", k)
	}
}

func (p *parser) string(m map[string]any, path, key, def string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch s := v.(type) {
	case string:
		return s
	case json.Number:
		return s.String()
	case int, int64, float64:
		return fmt.Sprint(s)
	}
	p.errorf("%s%s: must be text, got %v", path, key, v)
	return def
}

func (p *parser) int(m map[string]any, path, key string, def int) int {
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	n, ok := toInt64(v)
	if !ok || n > math.MaxInt32 || n < math.MinInt32 {
		p.errorf("%s%s: must be a whole number, got %v", path, key, v)
		return def
	}
	return int(n)
}

// deviceID is general.device_id, except for an old "bus:device" string
// (handled by the caller).
func (p *parser) deviceID(m map[string]any) int {
	if v, ok := m["device_id"].(string); ok && strings.Contains(v, ":") {
		return 0
	}
	return p.int(m, "general.", "device_id", 0)
}

func (p *parser) seconds(m map[string]any, path, key string, def int) time.Duration {
	n := p.int(m, path, key, def)
	if n < 0 {
		p.errorf("%s%s: must be 0 or more seconds, got %d", path, key, n)
		return 0
	}
	return time.Duration(n) * time.Second
}

func (p *parser) float(m map[string]any, path, key string) float64 {
	switch v := m[key].(type) {
	case int:
		return float64(v)
	case float64:
		return v
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return f
		}
	}
	p.errorf("%s%s: must be a number, got %v", path, key, m[key])
	return 0
}

func (p *parser) bool(m map[string]any, path, key string, def bool) bool {
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	b, ok := v.(bool)
	if !ok {
		p.errorf("%s%s: must be true or false, got %v", path, key, v)
		return def
	}
	return b
}

// toInt64 accepts YAML ints, JSON numbers and numeric strings.
func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case float64:
		if n != math.Trunc(n) {
			return 0, false
		}
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64)
		return i, err == nil
	}
	return 0, false
}

func isEmpty(v any) bool {
	switch x := v.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(x) == ""
	case map[string]any:
		for _, e := range x {
			if !isEmpty(e) {
				return false
			}
		}
		return true
	}
	return false
}
