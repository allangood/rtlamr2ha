package config

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	yaml "go.yaml.in/yaml/v3"

	"github.com/allangood/rtlamr2ha/internal/supervisor"
)

func write(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// noSupervisor makes any Supervisor lookup fail the test.
func noSupervisor(t *testing.T) Deps {
	return Deps{
		Getenv: func(string) string { return "" },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			t.Fatal("unexpected Supervisor call")
			return supervisor.MQTTService{}, nil
		},
	}
}

func load(t *testing.T, name, content string, deps Deps) (*Config, error) {
	t.Helper()
	return Load(context.Background(), write(t, name, content), deps)
}

func mustLoad(t *testing.T, name, content string, deps Deps) *Config {
	t.Helper()
	cfg, err := load(t, name, content, deps)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

const minimalYAML = `
mqtt:
  host: 10.0.0.1
meters:
  - id: 12345678
    protocol: scm
`

func TestMinimalConfigDefaults(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", minimalYAML, noSupervisor(t))

	g := cfg.General
	if g.SleepFor != 0 || g.WatchdogTimeout != 0 || g.Verbosity != "info" ||
		g.DeviceID != 0 || g.Gain != nil || g.ListenMode {
		t.Errorf("general defaults: %+v", g)
	}
	m := cfg.MQTT
	if m.Host != "10.0.0.1" || m.Port != 1883 || m.User != "" || m.TLSEnabled ||
		m.BaseTopic != "rtlamr" || m.HAAutodiscoveryTopic != "homeassistant" ||
		m.HAStatusTopic != "homeassistant/status" || m.DiscoveryInterval != 300*time.Second {
		t.Errorf("mqtt defaults: %+v", m)
	}
	if len(cfg.Meters) != 1 {
		t.Fatalf("meters: %+v", cfg.Meters)
	}
	mt := cfg.Meters[0]
	if mt.ID != "12345678" || mt.Protocol != "scm" || mt.Name != "Unknown Meter" ||
		mt.StateClass != "total_increasing" || mt.ExpireAfter != nil || mt.ForceUpdate != nil {
		t.Errorf("meter defaults: %+v", mt)
	}
	if len(cfg.Warnings) != 0 {
		t.Errorf("warnings: %v", cfg.Warnings)
	}
}

func TestFullConfig(t *testing.T) {
	ca := write(t, "ca.crt", "x")
	cert := write(t, "c.crt", "x")
	key := write(t, "c.key", "x")
	cfg := mustLoad(t, "c.yml", `
general:
  sleep_for: 60
  watchdog_timeout: 1800
  verbosity: debug
  device_id: 1
  gain: 19.7
mqtt:
  host: broker.lan
  port: 8883
  user: u
  password: p
  tls_enabled: true
  tls_insecure: true
  tls_ca: `+ca+`
  tls_cert: `+cert+`
  tls_keyfile: `+key+`
  ha_autodiscovery_topic: ha
  ha_status_topic: ha/status
  base_topic: meters
  discovery_interval: 120
meters:
  - id: 33333333
    protocol: scm+
    name: water
    format: "######.###"
    unit_of_measurement: "m³"
    icon: mdi:water
    device_class: water
    state_class: total
    expire_after: 900
    force_update: true
    manufacturer: Badger Meter
    model: ORION SE
`, noSupervisor(t))

	if cfg.General.SleepFor != time.Minute || cfg.General.WatchdogTimeout != 30*time.Minute ||
		cfg.General.Verbosity != "debug" || cfg.General.DeviceID != 1 ||
		cfg.General.Gain == nil || *cfg.General.Gain != 19.7 {
		t.Errorf("general: %+v", cfg.General)
	}
	m := cfg.MQTT
	if m.Port != 8883 || m.User != "u" || m.Password != "p" || !m.TLSEnabled || !m.TLSInsecure ||
		m.TLSCA != ca || m.TLSCert != cert || m.TLSKeyfile != key || m.BaseTopic != "meters" ||
		m.HAAutodiscoveryTopic != "ha" || m.HAStatusTopic != "ha/status" ||
		m.DiscoveryInterval != 2*time.Minute {
		t.Errorf("mqtt: %+v", m)
	}
	mt := cfg.Meters[0]
	if mt.ID != "33333333" || mt.Protocol != "scm+" || mt.Name != "water" || mt.Format != "######.###" ||
		mt.UnitOfMeasurement != "m³" || mt.Icon != "mdi:water" || mt.DeviceClass != "water" ||
		mt.StateClass != "total" || mt.ExpireAfter == nil || *mt.ExpireAfter != 900*time.Second ||
		mt.ForceUpdate == nil || !*mt.ForceUpdate || mt.Manufacturer != "Badger Meter" || mt.Model != "ORION SE" {
		t.Errorf("meter: %+v", mt)
	}
}

// What the Supervisor writes for the add-on: its defaults (including the
// obsolete, empty custom_parameters) and no MQTT host.
const addonOptions = `{
  "general": {"sleep_for": 60, "verbosity": "info", "listen_mode": false},
  "custom_parameters": {},
  "mqtt": {"ha_autodiscovery_topic": "homeassistant", "ha_status_topic": "homeassistant/status",
           "base_topic": "rtlamr", "discovery_interval": 300},
  "meters": [
    {"id": 22222222, "protocol": "r900", "name": "my_water_meter", "format": "######.###",
     "unit_of_measurement": "m³", "device_class": "water"}
  ]
}`

func TestAddonOptionsUseSupervisorBroker(t *testing.T) {
	deps := Deps{
		Getenv: func(k string) string {
			if k == supervisor.TokenEnv {
				return "tok"
			}
			return ""
		},
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			return supervisor.MQTTService{Host: "core-mosquitto", Port: 1883, Username: "addons", Password: "pw", SSL: true}, nil
		},
	}
	cfg := mustLoad(t, "options.json", addonOptions, deps)
	if !cfg.MQTT.FromSupervisor || cfg.MQTT.Host != "" {
		t.Fatalf("Load must leave the broker to Discover: %+v", cfg.MQTT)
	}
	if err := cfg.MQTT.Discover(context.Background(), deps, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}

	m := cfg.MQTT
	if m.Host != "core-mosquitto" || m.Port != 1883 || m.User != "addons" || m.Password != "pw" || !m.TLSEnabled {
		t.Errorf("mqtt from supervisor: %+v", m)
	}
	if cfg.General.SleepFor != time.Minute || cfg.Meters[0].ID != "22222222" || cfg.Meters[0].Protocol != "r900" {
		t.Errorf("config: %+v", cfg)
	}
	if len(cfg.Warnings) != 0 {
		t.Errorf("empty custom_parameters must not warn: %v", cfg.Warnings)
	}
}

func TestSupervisorLookupOnlyForSupervisorBroker(t *testing.T) {
	// The publisher asks again before reconnecting (rtlamr2mqtt PR #485),
	// but only when the broker came from the Supervisor.
	deps := Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			return supervisor.MQTTService{Host: "core-mosquitto", Port: 1883, Username: "addons", Password: "new"}, nil
		},
	}
	cfg := mustLoad(t, "options.json", addonOptions, deps)
	lookup := cfg.MQTT.SupervisorLookup(deps)
	if lookup == nil {
		t.Fatal("no lookup for a Supervisor broker")
	}
	if svc, err := lookup(context.Background()); err != nil || svc.Password != "new" {
		t.Errorf("lookup = %+v, %v", svc, err)
	}

	own := mustLoad(t, "c.yaml", minimalYAML, deps)
	if own.MQTT.SupervisorLookup(deps) != nil {
		t.Error("lookup for a configured broker")
	}
}

func TestConfiguredBrokerSkipsSupervisor(t *testing.T) {
	deps := noSupervisor(t)
	deps.Getenv = func(k string) string {
		if k == supervisor.TokenEnv {
			return "tok"
		}
		return ""
	}
	cfg := mustLoad(t, "c.yaml", minimalYAML, deps)
	if cfg.MQTT.Host != "10.0.0.1" {
		t.Fatalf("host = %q", cfg.MQTT.Host)
	}
}

func TestSupervisorLookupRetriesAndSaysWhy(t *testing.T) {
	// At boot the Supervisor or Mosquitto may not be ready: keep asking, and
	// log the reason (rtlamr2mqtt #482) instead of exiting.
	calls := 0
	deps := Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			calls++
			if calls < 4 {
				return supervisor.MQTTService{}, errors.New("400 Bad Request: No mqtt service available")
			}
			return supervisor.MQTTService{Host: "core-mosquitto", Port: 1883}, nil
		},
		SupervisorRetry: []time.Duration{time.Millisecond, 2 * time.Millisecond},
	}
	cfg := mustLoad(t, "options.json", addonOptions, deps)
	var logs bytes.Buffer
	if err := cfg.MQTT.Discover(context.Background(), deps, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
		t.Fatal(err)
	}
	if cfg.MQTT.Host != "core-mosquitto" || calls != 4 {
		t.Fatalf("host %q after %d calls", cfg.MQTT.Host, calls)
	}
	out := logs.String()
	for _, want := range []string{"No mqtt service available", "level=WARN", "level=ERROR", "attempt=3"} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
}

func TestSupervisorLookupStopsOnCancel(t *testing.T) {
	deps := Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			return supervisor.MQTTService{}, errors.New("down")
		},
		SupervisorRetry: []time.Duration{time.Hour},
	}
	cfg := mustLoad(t, "options.json", addonOptions, deps)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := cfg.MQTT.Discover(ctx, deps, slog.New(slog.DiscardHandler)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Discover = %v, want the context error", err)
	}
}

func TestNoBrokerOutsideAddon(t *testing.T) {
	_, err := load(t, "c.yaml", "meters: [{id: 1, protocol: scm}]", noSupervisor(t))
	if err == nil || !strings.Contains(err.Error(), "mqtt.host") {
		t.Fatalf("err = %v, want missing mqtt.host", err)
	}
}

func TestListenMode(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", `
general: {listen_mode: true, sleep_for: 300}
mqtt: {host: h}
`, noSupervisor(t))
	if !cfg.General.ListenMode || cfg.General.SleepFor != 0 || len(cfg.Meters) != 0 {
		t.Fatalf("general: %+v meters: %v", cfg.General, cfg.Meters)
	}
}

func TestMeterIDForms(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", `
mqtt: {host: h}
meters:
  - {id: "00042", protocol: SCM}
  - {id: 4294967295, protocol: r900}
`, noSupervisor(t))
	if cfg.Meters[0].ID != "42" || cfg.Meters[0].Protocol != "scm" {
		t.Errorf("meter 0: %+v", cfg.Meters[0])
	}
	if cfg.Meters[1].ID != "4294967295" {
		t.Errorf("meter 1: %+v", cfg.Meters[1])
	}
}

func TestOldBusDeviceIDWarns(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", `
general: {device_id: "003:007"}
mqtt: {host: h}
meters: [{id: 1, protocol: scm}]
`, noSupervisor(t))
	if cfg.General.DeviceID != 0 {
		t.Errorf("device_id = %d, want 0", cfg.General.DeviceID)
	}
	if len(cfg.Warnings) != 1 || !strings.Contains(cfg.Warnings[0], "bus:device") {
		t.Errorf("warnings = %q", cfg.Warnings)
	}
}

func TestObsoleteAndUnknownKeysWarn(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", `
general:
  rtltcp_host: "192.168.1.10:1234"
  sleepfor: 10
custom_parameters:
  rtltcp: "-s 2048000"
  rtlamr: "-unique=true"
mqtt: {host: h, colour: blue}
meters:
  - {id: 1, protocol: scm, meter_name: x}
`, noSupervisor(t))

	all := strings.Join(cfg.Warnings, "\n")
	for _, want := range []string{"custom_parameters", "general.rtltcp_host", "general.sleepfor",
		"mqtt.colour", "meters[0].meter_name"} {
		if !strings.Contains(all, want) {
			t.Errorf("no warning about %s in:\n%s", want, all)
		}
	}
}

func TestValidationErrors(t *testing.T) {
	cases := []struct {
		name, yaml, want string
	}{
		{"no meters", "mqtt: {host: h}", "no meters"},
		{"empty meters", "mqtt: {host: h}\nmeters: []", "no meters"},
		{"negative watchdog", "general: {watchdog_timeout: -1}\n" + minimalYAML, "general.watchdog_timeout"},
		{"negative sleep", "general: {sleep_for: -5}\n" + minimalYAML, "general.sleep_for"},
		{"bad verbosity", "general: {verbosity: loud}\n" + minimalYAML, "general.verbosity"},
		{"device id string", "general: {device_id: \"abc\"}\n" + minimalYAML, "general.device_id"},
		{"negative device", "general: {device_id: -1}\n" + minimalYAML, "general.device_id"},
		{"gain too high", "general: {gain: 80}\n" + minimalYAML, "general.gain"},
		{"bad port", "mqtt: {host: h, port: 70000}\nmeters: [{id: 1, protocol: scm}]", "mqtt.port"},
		{"bad protocol", "mqtt: {host: h}\nmeters: [{id: 1, protocol: zigbee}]", "meters[0].protocol"},
		{"missing protocol", "mqtt: {host: h}\nmeters: [{id: 1}]", "meters[0].protocol"},
		{"missing id", "mqtt: {host: h}\nmeters: [{protocol: scm}]", "meters[0].id"},
		{"bad id", "mqtt: {host: h}\nmeters: [{id: abc, protocol: scm}]", "meters[0].id"},
		{"zero id", "mqtt: {host: h}\nmeters: [{id: 0, protocol: scm}]", "meters[0].id"},
		{"id too big", "mqtt: {host: h}\nmeters: [{id: 4294967296, protocol: scm}]", "meters[0].id"},
		{"duplicate", "mqtt: {host: h}\nmeters: [{id: 1, protocol: scm}, {id: 1, protocol: scm}]", "meters[1]"},
		{"bad state_class", "mqtt: {host: h}\nmeters: [{id: 1, protocol: scm, state_class: sum}]", "meters[0].state_class"},
		{"format without #", "mqtt: {host: h}\nmeters: [{id: 1, protocol: scm, format: \"x.y\"}]", "meters[0].format"},
		{"negative expire", "mqtt: {host: h}\nmeters: [{id: 1, protocol: scm, expire_after: -1}]", "meters[0].expire_after"},
		{"wrong type", "general: {listen_mode: \"yes\"}\n" + minimalYAML, "general.listen_mode"},
		{"meters not a list", "mqtt: {host: h}\nmeters: {id: 1}", "meters"},
		{"tls ca missing", "mqtt: {host: h, tls_enabled: true, tls_ca: /nonexistent/ca.crt}\nmeters: [{id: 1, protocol: scm}]", "mqtt.tls_ca"},
		{"cert without key", "mqtt: {host: h, tls_enabled: true, tls_cert: /etc/hostname}\nmeters: [{id: 1, protocol: scm}]", "mqtt.tls_keyfile"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, "c.yaml", c.yaml, noSupervisor(t))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want mention of %q", err, c.want)
			}
		})
	}
}

func TestAllErrorsReportedTogether(t *testing.T) {
	_, err := load(t, "c.yaml", `
general: {verbosity: loud, sleep_for: -1}
mqtt: {host: h}
meters: [{id: abc, protocol: zigbee}]
`, noSupervisor(t))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"general.verbosity", "general.sleep_for", "meters[0].id", "meters[0].protocol"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %s in:\n%v", want, err)
		}
	}
}

func TestSameIDUnderTwoProtocolsIsRejected(t *testing.T) {
	// MQTT topics and Home Assistant unique_ids are keyed by meter ID alone
	// (rtlamr2mqtt compatibility), so two meters with one ID would collide.
	_, err := load(t, "c.yaml", "mqtt: {host: h}\nmeters: [{id: 7, protocol: idm}, {id: 7, protocol: netidm}]", noSupervisor(t))
	if err == nil || !strings.Contains(err.Error(), "meters[1]") || !strings.Contains(err.Error(), "meters[0]") {
		t.Fatalf("err = %v, want duplicate ID error naming both meters", err)
	}
}

func TestListenModeNeedsNoBroker(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", "general: {listen_mode: true}", noSupervisor(t))
	if !cfg.General.ListenMode || cfg.MQTT.Host != "" {
		t.Fatalf("config: %+v", cfg)
	}
}

func TestFileErrors(t *testing.T) {
	if _, err := Load(context.Background(), filepath.Join(t.TempDir(), "missing.yaml"), noSupervisor(t)); err == nil {
		t.Error("missing file accepted")
	}
	if _, err := load(t, "c.toml", "x = 1", noSupervisor(t)); err == nil {
		t.Error("unsupported extension accepted")
	}
	if _, err := load(t, "c.yaml", "mqtt: [unclosed", noSupervisor(t)); err == nil {
		t.Error("malformed YAML accepted")
	}
	if _, err := load(t, "c.json", "{", noSupervisor(t)); err == nil {
		t.Error("malformed JSON accepted")
	}
	if _, err := load(t, "c.yaml", "", noSupervisor(t)); err == nil {
		t.Error("empty file accepted")
	}
}

func TestFind(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.json")
	b := filepath.Join(dir, "b.yaml")
	if err := os.WriteFile(b, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := Find([]string{a, b})
	if err != nil || got != b {
		t.Fatalf("Find = %q, %v; want %q", got, err, b)
	}
	if err := os.WriteFile(a, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, _ := Find([]string{a, b}); got != a {
		t.Fatalf("Find = %q, want first match %q", got, a)
	}
	if _, err := Find([]string{filepath.Join(dir, "none")}); err == nil {
		t.Fatal("Find with no files: want error")
	}
}

func TestPasswordNeverLogged(t *testing.T) {
	cfg := mustLoad(t, "c.yaml", `
mqtt: {host: h, user: u, password: hunter2}
meters: [{id: 1, protocol: scm}]
`, noSupervisor(t))

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logger.Info("config", slog.Any("mqtt", cfg.MQTT), slog.Any("config", cfg))
	if strings.Contains(buf.String(), "hunter2") {
		t.Fatalf("password logged: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "u") {
		t.Fatalf("expected other fields to be logged: %s", buf.String())
	}
}

// The shipped example must always load cleanly.
func TestExampleConfigLoads(t *testing.T) {
	cfg, err := Load(context.Background(), "../../rtlamr2ha.example.yaml", noSupervisor(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Warnings) != 0 {
		t.Errorf("example produces warnings: %v", cfg.Warnings)
	}
	if len(cfg.Meters) != 2 || cfg.Meters[0].Protocol != "scm+" || cfg.Meters[1].Protocol != "r900" {
		t.Errorf("meters: %+v", cfg.Meters)
	}
}

// The Home Assistant add-on's options schema (addon/config.yaml) and this
// loader must agree: every key the add-on UI offers is understood, and the
// add-on's default options load (once a meter is added).
func TestAddonSchemaMatchesLoader(t *testing.T) {
	b, err := os.ReadFile("../../addon/config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var addon struct {
		Options map[string]any `yaml:"options"`
		Schema  struct {
			General map[string]any   `yaml:"general"`
			MQTT    map[string]any   `yaml:"mqtt"`
			Meters  []map[string]any `yaml:"meters"`
		} `yaml:"schema"`
	}
	if err := yaml.Unmarshal(b, &addon); err != nil {
		t.Fatal(err)
	}
	obsolete := []string{"rtltcp_host", "custom_parameters"} // tolerated in old configs, never offered
	check := func(section string, schema map[string]any, known []string) {
		for k := range schema {
			if !slices.Contains(known, k) || slices.Contains(obsolete, k) {
				t.Errorf("add-on schema offers %s.%s, which the loader ignores", section, k)
			}
		}
	}
	check("general", addon.Schema.General, generalKeys)
	check("mqtt", addon.Schema.MQTT, mqttKeys)
	if len(addon.Schema.Meters) != 1 {
		t.Fatalf("schema meters: %v", addon.Schema.Meters)
	}
	check("meters[]", addon.Schema.Meters[0], meterKeys)

	// Default options as the Supervisor writes them, plus one meter.
	opts := addon.Options
	opts["meters"] = []any{map[string]any{"id": 12345678, "protocol": "scm", "name": "m"}}
	j, err := json.Marshal(opts)
	if err != nil {
		t.Fatal(err)
	}
	deps := Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			return supervisor.MQTTService{Host: "core-mosquitto", Port: 1883}, nil
		},
	}
	cfg := mustLoad(t, "options.json", string(j), deps)
	if len(cfg.Warnings) != 0 {
		t.Errorf("add-on defaults produce warnings: %v", cfg.Warnings)
	}
}
