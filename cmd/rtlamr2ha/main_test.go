package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/testfiles"
)

func capture(t *testing.T) string { return testfiles.Path(t, "synth_mixed_cl32.bin") }

func runCmd(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestReplayPrintsConfiguredMeters(t *testing.T) {
	code, out, errOut := runCmd(t, "--replay", capture(t), "--symbol-length", "32",
		"--meter", "scm:17569243", "--meter", "idm:33333333")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}

	var got []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		var r readingJSON
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("bad JSON line %q: %v", line, err)
		}
		got = append(got, r.Protocol+":"+r.MeterID)
		if r.Time == "" || r.Attributes == nil {
			t.Errorf("incomplete reading: %+v", r)
		}
	}
	want := []string{"scm:17569243", "idm:33333333", "scm:17569243"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestReplayListenModeLogsEachMeterOnce(t *testing.T) {
	code, out, errOut := runCmd(t, "--replay", capture(t), "--symbol-length", "32")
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

func TestUsageErrors(t *testing.T) {
	cases := [][]string{
		{}, // no source
		{"--replay", capture(t), "--meter", "scm"},   // bad meter flag
		{"--replay", capture(t), "--meter", "foo:1"}, // unknown protocol
		{"--replay", capture(t), "--verbosity", "loud"},
		{"stray-arg"},
	}
	for _, args := range cases {
		if code, _, _ := runCmd(t, args...); code == 0 {
			t.Errorf("%v: exit 0, want an error", args)
		}
	}
}
