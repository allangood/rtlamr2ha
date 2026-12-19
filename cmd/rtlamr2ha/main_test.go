package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/supervisor"
	"github.com/allangood/rtlamr2ha/internal/testfiles"
)

func capture(t *testing.T) string { return testfiles.Path(t, "synth_mixed_cl32.bin") }

func writeConfig(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// noEnv: no Supervisor, so configs must name their broker.
var noEnv = config.Deps{Getenv: func(string) string { return "" }}

func runCmd(t *testing.T, deps config.Deps, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, args, &stdout, &stderr, deps)
	return code, stdout.String(), stderr.String()
}

func readings(t *testing.T, out string) []string {
	t.Helper()
	var got []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		var r readingJSON
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("bad JSON line %q: %v", line, err)
		}
		if r.Time == "" || r.Attributes == nil {
			t.Errorf("incomplete reading: %+v", r)
		}
		got = append(got, r.Protocol+":"+r.MeterID)
	}
	return got
}

func TestReplayWithConfiguredMeters(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", `
mqtt: {host: localhost}
meters:
  - {id: 17569243, protocol: scm, name: electric}
  - {id: 33333333, protocol: idm, name: gas}
`)
	code, out, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	// The repeated identical SCM message is suppressed; the NetIDM decode
	// of the IDM packet is not reported (protocol mismatch).
	want := []string{"scm:17569243", "idm:33333333", "scm:17569243"}
	if got := readings(t, out); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestListenModeFromConfig(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", "general: {listen_mode: true}\nmqtt: {host: localhost}\n")
	code, out, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if out != "" {
		t.Errorf("listen mode printed readings: %q", out)
	}
	if n := strings.Count(errOut, "meter_id=17569243"); n != 1 {
		t.Errorf("meter 17569243 logged %d times, want 1:\n%s", n, errOut)
	}
	for _, id := range []string{"70123456", "33333333", "1550123456"} {
		if !strings.Contains(errOut, "meter_id="+id) {
			t.Errorf("meter %s not logged:\n%s", id, errOut)
		}
	}
}

func TestAddonOptionsWithSupervisorBroker(t *testing.T) {
	cfg := writeConfig(t, "options.json", `{
		"general": {"sleep_for": 0, "verbosity": "info", "listen_mode": false},
		"custom_parameters": {"rtlamr": "-unique=true"},
		"mqtt": {"base_topic": "rtlamr"},
		"meters": [{"id": 70123456, "protocol": "scm+", "name": "water"}]
	}`)
	deps := config.Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			return supervisor.MQTTService{Host: "core-mosquitto", Port: 1883, Username: "addons", Password: "pw"}, nil
		},
	}
	code, out, errOut := runCmd(t, deps, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if got := readings(t, out); strings.Join(got, ",") != "scm+:70123456" {
		t.Errorf("readings = %v", got)
	}
	if !strings.Contains(errOut, "level=WARN") || !strings.Contains(errOut, "custom_parameters is obsolete") {
		t.Errorf("obsolete custom_parameters not warned about:\n%s", errOut)
	}
	if !strings.Contains(errOut, "core-mosquitto") || strings.Contains(errOut, "=pw") {
		t.Errorf("broker not logged, or password leaked:\n%s", errOut)
	}
}

func TestManualGainReachesTuning(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", "general: {gain: 19.7}\nmqtt: {host: h}\nmeters: [{id: 1, protocol: scm}]\n")
	code, _, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if !strings.Contains(errOut, "auto_gain=false") {
		t.Errorf("manual gain not applied:\n%s", errOut)
	}
}

func TestErrors(t *testing.T) {
	good := writeConfig(t, "c.yaml", "mqtt: {host: h}\nmeters: [{id: 1, protocol: scm}]\n")
	bad := writeConfig(t, "bad.yaml", "mqtt: {host: h}\nmeters: [{id: 1, protocol: zigbee}]\n")

	cases := []struct {
		name     string
		args     []string
		code     int
		inStderr string
	}{
		{"invalid config", []string{"--config", bad, "--replay", "x"}, 2, "meters[0].protocol"},
		{"missing config", []string{"--config", filepath.Join(t.TempDir(), "none.yaml")}, 2, "read config"},
		{"no source", []string{"--config", good}, 1, "direct USB is not implemented yet"},
		{"stray argument", []string{"--config", good, "extra"}, 2, "unexpected arguments"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			code, _, errOut := runCmd(t, noEnv, c.args...)
			if code != c.code || !strings.Contains(errOut, c.inStderr) {
				t.Fatalf("exit %d (want %d), stderr:\n%s\nwant it to mention %q", code, c.code, errOut, c.inStderr)
			}
		})
	}
}

func TestVersion(t *testing.T) {
	code, out, _ := runCmd(t, noEnv, "--version")
	if code != 0 || strings.TrimSpace(out) != version {
		t.Fatalf("exit %d, out %q", code, out)
	}
}
