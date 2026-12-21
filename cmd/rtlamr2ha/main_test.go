package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/mqtt/mqtttest"
	"github.com/allangood/rtlamr2ha/internal/sdr/usb"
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

// noEnv: no Supervisor (configs must name their broker), and no waiting for
// a dongle.
var noEnv = env{Config: config.Deps{Getenv: func(string) string { return "" }}}

func runCmd(t *testing.T, e env, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, args, &stdout, &stderr, e)
	return code, stdout.String(), stderr.String()
}

func hostPort(t *testing.T, addr string) (string, string) {
	t.Helper()
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return h, p
}

// TestReplayToMQTT is the end-to-end path: IQ samples in, Home Assistant
// MQTT messages out.
func TestReplayToMQTT(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	host, port := hostPort(t, b.Addr)
	cfg := writeConfig(t, "c.yaml", fmt.Sprintf(`
mqtt: {host: %s, port: %s}
meters:
  - {id: 17569243, protocol: scm, name: electric, format: "####.##"}
  - {id: 33333333, protocol: idm, name: gas}
`, host, port))

	code, _, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}

	for _, id := range []string{"17569243", "33333333"} {
		b.WaitFor(0, 1, mqtttest.Topic("homeassistant/device/"+id+"/config"))
	}
	// The identical repeat of 101714 is suppressed; the NetIDM decode of the
	// IDM packet is not reported (protocol mismatch).
	var got []string
	for _, m := range b.WaitFor(0, 3, func(m mqtttest.Message) bool { return strings.HasSuffix(m.Topic, "/state") }) {
		reading, _, found := strings.Cut(m.Payload, `,"lastseen"`)
		if !found {
			t.Fatalf("state without lastseen: %s", m.Payload)
		}
		got = append(got, m.Topic+" "+reading+"}")
	}
	want := []string{
		`rtlamr/17569243/state {"reading":"1017.14"}`,
		`rtlamr/33333333/state {"reading":4242424}`,
		`rtlamr/17569243/state {"reading":"1017.15"}`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("states:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	attrs := b.WaitFor(0, 1, mqtttest.Topic("rtlamr/33333333/attributes"))[0]
	if !strings.Contains(attrs.Payload, `"protocol":"idm"`) || strings.Contains(attrs.Payload, "ERTSerialNumber") {
		t.Errorf("attributes = %s", attrs.Payload)
	}

	// The replay ended: the publisher went offline cleanly. The test broker
	// records through an inline subscription, which delivers asynchronously,
	// so wait for "offline" before checking that nothing came after it.
	b.WaitFor(0, 1, func(m mqtttest.Message) bool { return m.Topic == "rtlamr/status" && m.Payload == "offline" })
	all := b.All()
	if last := all[len(all)-1]; last.Topic != "rtlamr/status" || last.Payload != "offline" {
		t.Errorf("last message = %+v, want offline status", last)
	}
}

func TestAddonUsesSupervisorBroker(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	host, port := hostPort(t, b.Addr)
	var portNum int
	_, _ = fmt.Sscan(port, &portNum)

	cfg := writeConfig(t, "options.json", `{
		"general": {"sleep_for": 0, "verbosity": "info", "listen_mode": false},
		"custom_parameters": {"rtlamr": "-unique=true"},
		"mqtt": {"base_topic": "rtlamr"},
		"meters": [{"id": 70123456, "protocol": "scm+", "name": "water"}]
	}`)
	deps := env{Config: config.Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			return supervisor.MQTTService{Host: host, Port: portNum, Username: "addons", Password: "pw"}, nil
		},
	}}
	code, _, errOut := runCmd(t, deps, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/70123456/state"))
	if !strings.Contains(errOut, "custom_parameters is obsolete") {
		t.Errorf("obsolete custom_parameters not warned about:\n%s", errOut)
	}
	if strings.Contains(errOut, "=pw") {
		t.Errorf("password leaked into logs:\n%s", errOut)
	}
}

func TestSupervisorBrokerIsLookedUpAgainOnReconnect(t *testing.T) {
	// The broker the Supervisor named at startup is gone (Mosquitto
	// reinstalled or replaced); asking again finds the new one.
	b := mqtttest.Start(t, "", map[string]string{"addons": "new"})
	host, port := hostPort(t, b.Addr)
	var portNum int
	_, _ = fmt.Sscan(port, &portNum)
	deadHost, deadPort := hostPort(t, mqtttest.FreeAddr(t))
	var deadPortNum int
	_, _ = fmt.Sscan(deadPort, &deadPortNum)

	cfg := writeConfig(t, "options.json", `{
		"general": {"sleep_for": 0, "verbosity": "info", "listen_mode": false},
		"mqtt": {"base_topic": "rtlamr"},
		"meters": [{"id": 70123456, "protocol": "scm+", "name": "water"}]
	}`)
	var calls atomic.Int32
	deps := env{Config: config.Deps{
		Getenv: func(k string) string { return map[string]string{supervisor.TokenEnv: "tok"}[k] },
		Supervisor: func(context.Context) (supervisor.MQTTService, error) {
			if calls.Add(1) == 1 {
				return supervisor.MQTTService{Host: deadHost, Port: deadPortNum, Username: "addons", Password: "old"}, nil
			}
			return supervisor.MQTTService{Host: host, Port: portNum, Username: "addons", Password: "new"}, nil
		},
	}}
	code, _, errOut := runCmd(t, deps, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/70123456/state"))
	if !strings.Contains(errOut, "MQTT broker changed") {
		t.Errorf("broker change not logged:\n%s", errOut)
	}
	if strings.Contains(errOut, "=new") || strings.Contains(errOut, "=old") {
		t.Errorf("password leaked into logs:\n%s", errOut)
	}
}

func TestListenModeLogsMetersAndNeedsNoBroker(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", "general: {listen_mode: true}\n")
	code, out, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "32")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if out != "" {
		t.Errorf("stdout: %q", out)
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

func TestManualGainReachesTuning(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", "general: {gain: 19.7, listen_mode: true}\n")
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
		{"stray argument", []string{"--config", good, "extra"}, 2, "unexpected arguments"},
		{"record seconds", []string{"--config", good, "--record", "x", "--record-seconds", "0"}, 2, "--record-seconds"},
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

// sleep_for from the config reaches the pipeline: after every meter has
// reported, the (replayed) receiver closes, and is reopened a second later.
func TestSleepForFromConfig(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	host, port := hostPort(t, b.Addr)
	cfg := writeConfig(t, "c.yaml", fmt.Sprintf(`
general: {sleep_for: 1}
mqtt: {host: %s, port: %s}
meters: [{id: 70123456, protocol: scm+}]
`, host, port))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	var stderr bytes.Buffer
	go func() {
		done <- run(ctx, []string{"--config", cfg, "--replay", capture(t), "--symbol-length", "32"},
			&bytes.Buffer{}, &stderr, noEnv)
	}()

	states := b.WaitFor(0, 2, mqtttest.Topic("rtlamr/70123456/state"))
	if gap := states[1].At.Sub(states[0].At); gap < 900*time.Millisecond {
		t.Errorf("second round after %v, want about sleep_for (1s)", gap)
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "all meters read, receiver closed") {
		t.Errorf("sleep cycle not logged:\n%s", stderr.String())
	}
}

// --record saves what the receiver got; replaying the recording decodes the
// same meters.
func TestRecordThenReplay(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", "general: {listen_mode: true}\n")
	rec := filepath.Join(t.TempDir(), "capture.bin")

	code, _, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "32",
		"--record", rec, "--record-seconds", "60")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if !strings.Contains(errOut, "recording saved") {
		t.Errorf("no recording log:\n%s", errOut)
	}

	original, err := os.ReadFile(capture(t))
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := os.ReadFile(rec)
	if err != nil {
		t.Fatal(err)
	}
	// The replay pads the end with silence; the recording holds the whole
	// capture plus that padding.
	if !bytes.HasPrefix(recorded, original) {
		t.Fatalf("recording (%d bytes) does not start with the %d replayed bytes", len(recorded), len(original))
	}
	meta, err := os.ReadFile(rec + ".json")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"sample_rate": 1048576`, `"chip_length": 32`, `"gain": "auto"`} {
		if !strings.Contains(string(meta), want) {
			t.Errorf("metadata lacks %s:\n%s", want, meta)
		}
	}

	_, _, again := runCmd(t, noEnv, "--config", cfg, "--replay", rec, "--symbol-length", "32")
	for _, id := range []string{"17569243", "70123456", "33333333", "1550123456"} {
		if !strings.Contains(again, "meter_id="+id) {
			t.Errorf("meter %s not found when replaying the recording:\n%s", id, again)
		}
	}
}

func TestRecordLimit(t *testing.T) {
	// One second at the cl32 sample rate (1048576 S/s) is 2 MiB: more than
	// the capture, so use a cl8 decoder rate (262144 S/s, 512 KiB/s) to cut
	// the 742 KiB capture short.
	cfg := writeConfig(t, "c.yaml", "general: {listen_mode: true}\n")
	rec := filepath.Join(t.TempDir(), "capture.bin")
	code, _, errOut := runCmd(t, noEnv, "--config", cfg, "--replay", capture(t), "--symbol-length", "8",
		"--record", rec, "--record-seconds", "1")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	info, err := os.Stat(rec)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 262144*2 {
		t.Fatalf("recorded %d bytes, want exactly 1 s = %d", info.Size(), 262144*2)
	}
}

func TestInterruptWhileWaitingForDongleIsClean(t *testing.T) {
	cfg := writeConfig(t, "c.yaml", "general: {listen_mode: true}\n")
	none := func() ([]usb.DeviceInfo, error) { return nil, nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	var stderr bytes.Buffer
	go func() {
		done <- run(ctx, []string{"--config", cfg}, &bytes.Buffer{}, &stderr, env{ListDevices: none})
	}()
	time.Sleep(200 * time.Millisecond) // waiting for the dongle, which never comes
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit %d after interrupt, want 0:\n%s", code, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
}

func TestWaitsForTheDongleUntilItAppears(t *testing.T) {
	// No give-up: the dongle is plugged in late (rtlamr2mqtt #441).
	var calls atomic.Int32
	list := func() ([]usb.DeviceInfo, error) {
		if calls.Add(1) < 5 {
			return nil, nil
		}
		return []usb.DeviceInfo{{Index: 0, Name: "fake"}}, nil
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	e := env{ListDevices: list, USBPoll: time.Millisecond, USBRemind: 2 * time.Millisecond}
	if err := waitForDongle(context.Background(), 0, e, logger); err != nil {
		t.Fatalf("waitForDongle = %v", err)
	}
	out := logs.String()
	for _, want := range []string{"level=WARN msg=\"waiting for the RTL-SDR dongle\"",
		"level=ERROR msg=\"waiting for the RTL-SDR dongle\"", "RTL-SDR found"} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s:\n%s", want, out)
		}
	}
}
