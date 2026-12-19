package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/sdr/rtltcp/rtltcptest"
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

func TestRtlTcpSource(t *testing.T) {
	// The file streamed by a fake rtl_tcp server, then the connection is held
	// open: the command keeps running until cancelled.
	srv := &rtltcptest.Server{Samples: mustRead(t, capture(t)), Then: rtltcptest.Stall}
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{"--rtltcp", srv.Addr(), "--symbol-length", "32",
			"--meter", "scm+:70123456"}, &stdout, &stderr)
	}()

	srv.WaitCommands(3)
	time.Sleep(500 * time.Millisecond) // decode the streamed samples
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"meter_id":"70123456"`) {
		t.Fatalf("no SCM+ reading:\nstdout: %s\nstderr: %s", stdout.String(), stderr.String())
	}
}

func TestUsageErrors(t *testing.T) {
	cases := [][]string{
		{}, // no source
		{"--replay", capture(t), "--rtltcp", "x:1"},  // two sources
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

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
