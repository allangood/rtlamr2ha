package mqtt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/ha"
	"github.com/allangood/rtlamr2ha/internal/meter"
	"github.com/allangood/rtlamr2ha/internal/mqtt/mqtttest"
)

// ---- publisher under test --------------------------------------------------

var meters = []config.Meter{
	{ID: "33333333", Protocol: "scm+", Name: "water", Format: "######.###", StateClass: "total_increasing"},
	{ID: "22222222", Protocol: "r900", Name: "energy", StateClass: "total_increasing"},
}

func mqttConfig(addr string) config.MQTT {
	host, port, _ := net.SplitHostPort(addr)
	var p int
	_, _ = fmt.Sscan(port, &p)
	return config.MQTT{
		Host: host, Port: p, BaseTopic: "rtlamr",
		HAAutodiscoveryTopic: "homeassistant", HAStatusTopic: "homeassistant/status",
	}
}

type running struct {
	p        *Publisher
	readings chan meter.Reading
	cancel   context.CancelFunc
	done     chan error
}

func start(t *testing.T, cfg config.MQTT, ms []config.Meter, tweak func(*Options)) *running {
	t.Helper()
	opts := Options{
		Config:        cfg,
		Meters:        ms,
		Version:       "test",
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		HAOnlineDelay: 50 * time.Millisecond,
		RetryDelay:    100 * time.Millisecond,
	}
	if tweak != nil {
		tweak(&opts)
	}
	p, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{p: p, readings: make(chan meter.Reading, 10), cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- p.Run(ctx, r.readings) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-r.done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("publisher did not stop")
		}
	})
	return r
}

func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		r.done <- err // for Cleanup
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("publisher did not stop")
		return nil
	}
}

func reading(id, protocol string, consumption uint64) meter.Reading {
	return meter.Reading{
		MeterID: id, Protocol: protocol, Consumption: consumption,
		Time:       time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC),
		Attributes: map[string]any{"Tamper": json.Number("258")},
		Checksum:   []byte{1, 2},
	}
}

// ---- tests -----------------------------------------------------------------

func TestOnConnectPublishesDiscoveryThenOnline(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	start(t, mqttConfig(b.Addr), meters, nil)

	online := b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))[0]
	for _, m := range meters {
		got := b.WaitFor(0, 1, mqtttest.Topic("homeassistant/device/"+m.ID+"/config"))[0]
		want, err := ha.DiscoveryPayload("rtlamr", m, "test")
		if err != nil {
			t.Fatal(err)
		}
		if got.Payload != string(want) {
			t.Errorf("discovery for %s:\n got %s\nwant %s", m.ID, got.Payload, want)
		}
		if got.At.After(online.At) {
			t.Errorf("discovery for %s published after online", m.ID)
		}
	}
}

func TestPublishesReading(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	r := start(t, mqttConfig(b.Addr), meters, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	from := b.Count()

	r.readings <- reading("33333333", "scm+", 1978226)

	state := b.WaitFor(from, 1, mqtttest.Topic("rtlamr/33333333/state"))[0]
	if want := `{"reading":"001978.226","lastseen":"2026-12-19T10:00:00+00:00"}`; state.Payload != want {
		t.Errorf("state = %s, want %s", state.Payload, want)
	}
	attrs := b.WaitFor(from, 1, mqtttest.Topic("rtlamr/33333333/attributes"))[0]
	if want := `{"Tamper":258,"protocol":"scm+"}`; attrs.Payload != want {
		t.Errorf("attributes = %s, want %s", attrs.Payload, want)
	}
	// rtlamr2mqtt marked the meters online before every state update.
	online := b.WaitFor(from, 1, mqtttest.Payload("rtlamr/status", "online"))[0]
	if online.At.After(state.At) {
		t.Error("online not published before the state")
	}
}

func TestRediscoveryWhenHomeAssistantComesOnline(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	start(t, mqttConfig(b.Addr), meters, func(o *Options) { o.HAOnlineDelay = 300 * time.Millisecond })
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	time.Sleep(100 * time.Millisecond) // let the subscription settle
	from := b.Count()

	sent := time.Now()
	b.Publish("homeassistant/status", "online")

	got := b.WaitFor(from, 1, mqtttest.Topic("homeassistant/device/33333333/config"))[0]
	if delay := got.At.Sub(sent); delay < 250*time.Millisecond {
		t.Errorf("rediscovery after %v; Home Assistant needs a delay before it accepts discovery", delay)
	}
	b.WaitFor(from, 1, mqtttest.Payload("rtlamr/status", "online"))

	// "offline" from Home Assistant does not trigger anything.
	from = b.Count()
	b.Publish("homeassistant/status", "offline")
	time.Sleep(500 * time.Millisecond)
	for _, m := range b.All()[from:] {
		if strings.HasPrefix(m.Topic, "homeassistant/device/") {
			t.Errorf("unexpected discovery after HA offline: %s", m.Topic)
		}
	}
}

func TestPeriodicDiscovery(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	cfg := mqttConfig(b.Addr)
	cfg.DiscoveryInterval = 200 * time.Millisecond
	start(t, cfg, meters, nil)

	// Initial discovery plus at least two periodic ones.
	b.WaitFor(0, 3, mqtttest.Topic("homeassistant/device/22222222/config"))
}

func TestNoPeriodicDiscoveryWhenDisabled(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	start(t, mqttConfig(b.Addr), meters, nil) // DiscoveryInterval 0
	b.WaitFor(0, 1, mqtttest.Topic("homeassistant/device/22222222/config"))
	time.Sleep(500 * time.Millisecond)
	if n := len(b.WaitFor(0, 1, mqtttest.Topic("homeassistant/device/22222222/config"))); n != 1 {
		t.Fatalf("%d discoveries, want 1", n)
	}
}

func TestLastWillAndReconnectAfterConnectionLoss(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	r := start(t, mqttConfig(b.Addr), meters, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	from := b.Count()

	r.p.terminateConnectionForTest()

	// The broker publishes the last will, then the publisher reconnects and
	// announces everything again.
	b.WaitFor(from, 1, mqtttest.Payload("rtlamr/status", "offline"))
	b.WaitFor(from, 1, mqtttest.Topic("homeassistant/device/33333333/config"))
	b.WaitFor(from, 1, mqtttest.Payload("rtlamr/status", "online"))

	from = b.Count()
	r.readings <- reading("22222222", "r900", 42)
	b.WaitFor(from, 1, mqtttest.Topic("rtlamr/22222222/state"))
}

func TestReadingWhileBrokerIsDownIsPublishedAfterReconnect(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	r := start(t, mqttConfig(b.Addr), meters, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))

	b.Kill()
	r.readings <- reading("22222222", "r900", 7)
	time.Sleep(300 * time.Millisecond)
	b.Restart(nil)

	// On the new broker: discovery and online come first, then the reading.
	got := b.WaitFor(0, 1, mqtttest.Topic("rtlamr/22222222/state"))[0]
	disc := b.WaitFor(0, 1, mqtttest.Topic("homeassistant/device/22222222/config"))[0]
	if disc.At.After(got.At) {
		t.Errorf("reading published before discovery after reconnect")
	}
}

// A publish can fail on a connection autopaho has not yet noticed is dead.
// Retrying at once would fail again inside that window and drop the reading
// (this happened during broker restarts); the publisher must wait for the
// reconnection instead.
func TestReadingSurvivesDyingConnection(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	p, err := New(Options{
		Config: mqttConfig(b.Addr), Meters: meters, Version: "test",
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		RetryDelay: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	p.failPublish = func(topic string) error {
		// Fail state publishes until the connection has been replaced.
		if strings.HasSuffix(topic, "/state") && p.gen.Load() < 2 {
			once.Do(func() { go p.terminateConnectionForTest() })
			return errors.New("simulated dying connection")
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	readings := make(chan meter.Reading, 1)
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, readings) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}()

	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	readings <- reading("22222222", "r900", 5)
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/22222222/state"))
}

func TestConnectsImmediately(t *testing.T) {
	// The retry delay applies between failed attempts, not before the first
	// one (autopaho calls the backoff for attempt 0 too).
	b := mqtttest.Start(t, "", nil)
	start(t, mqttConfig(b.Addr), meters, func(o *Options) { o.RetryDelay = 30 * time.Second })
	begin := time.Now()
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("first connection took %v", d)
	}
}

func TestBrokerUnavailableAtStart(t *testing.T) {
	addr := mqtttest.FreeAddr(t)
	r := start(t, mqttConfig(addr), meters, nil)
	time.Sleep(300 * time.Millisecond) // publisher retrying

	b := mqtttest.Start(t, addr, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	r.readings <- reading("22222222", "r900", 1)
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/22222222/state"))
}

func TestGracefulShutdownPublishesOffline(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	r := start(t, mqttConfig(b.Addr), meters, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))

	if err := r.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}
	msgs := b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "offline"))
	last := b.All()
	if final := last[len(last)-1]; final.Topic != "rtlamr/status" || final.Payload != "offline" {
		t.Errorf("last message %v, want offline status (got %d offline)", final, len(msgs))
	}
}

func TestClosedReadingsFlushThenStop(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	r := start(t, mqttConfig(b.Addr), meters, nil)

	r.readings <- reading("33333333", "scm+", 1)
	r.readings <- reading("22222222", "r900", 2)
	close(r.readings)

	select {
	case err := <-r.done:
		r.done <- err
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after readings closed")
	}
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/33333333/state"))
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/22222222/state"))
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "offline"))
}

func TestExpireAfterRefresh(t *testing.T) {
	// With expire_after, the last state is re-sent at half the expiry, so a
	// meter whose value does not change (and so is deduplicated) does not
	// become unavailable in Home Assistant.
	b := mqtttest.Start(t, "", nil)
	expire := time.Second
	ms := []config.Meter{{ID: "5", Protocol: "scm", Name: "m", StateClass: "total", ExpireAfter: &expire}}
	r := start(t, mqttConfig(b.Addr), ms, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))

	r.readings <- reading("5", "scm", 9)
	states := b.WaitFor(0, 3, mqtttest.Topic("rtlamr/5/state"))
	for _, s := range states[1:] {
		if s.Payload != states[0].Payload {
			t.Errorf("refresh payload %s differs from original %s", s.Payload, states[0].Payload)
		}
	}
	if gap := states[1].At.Sub(states[0].At); gap < 400*time.Millisecond || gap > 900*time.Millisecond {
		t.Errorf("refresh after %v, want about expire_after/2 (500ms)", gap)
	}
}

func TestNoRefreshWithoutExpireAfter(t *testing.T) {
	b := mqtttest.Start(t, "", nil)
	r := start(t, mqttConfig(b.Addr), meters, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	r.readings <- reading("22222222", "r900", 9)
	b.WaitFor(0, 1, mqtttest.Topic("rtlamr/22222222/state"))
	time.Sleep(700 * time.Millisecond)
	if n := len(b.WaitFor(0, 1, mqtttest.Topic("rtlamr/22222222/state"))); n != 1 {
		t.Fatalf("%d state messages, want 1", n)
	}
}

func TestCredentials(t *testing.T) {
	b := mqtttest.Start(t, "", map[string]string{"user": "secret"})

	bad := mqttConfig(b.Addr)
	bad.User, bad.Password = "user", "wrong"
	rb := start(t, bad, meters, nil)
	time.Sleep(500 * time.Millisecond)
	if n := b.Count(); n != 0 {
		t.Fatalf("%d messages with a wrong password:\n%s", n, b.Dump())
	}
	_ = rb.stop(t)

	good := mqttConfig(b.Addr)
	good.User, good.Password = "user", "secret"
	start(t, good, meters, nil)
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
}

func TestTLSConfig(t *testing.T) {
	cfg := config.MQTT{Host: "h", Port: 8883, TLSEnabled: true, TLSInsecure: true}
	tlsCfg, err := tlsConfig(cfg)
	if err != nil || tlsCfg == nil || !tlsCfg.InsecureSkipVerify {
		t.Fatalf("tlsConfig = %+v, %v", tlsCfg, err)
	}
	if c, _ := tlsConfig(config.MQTT{}); c != nil {
		t.Error("TLS config without tls_enabled")
	}
	bad := cfg
	bad.TLSCA = "/nonexistent/ca.crt"
	if _, err := tlsConfig(bad); err == nil {
		t.Error("missing CA accepted")
	}
	notPEM := cfg
	notPEM.TLSCA = "publisher_test.go"
	if _, err := tlsConfig(notPEM); err == nil {
		t.Error("non-PEM CA accepted")
	}
	if u := brokerURL(cfg); u.Scheme != "mqtts" || u.Host != "h:8883" {
		t.Errorf("URL = %v", u)
	}
	if u := brokerURL(config.MQTT{Host: "::1", Port: 1883}); u.String() != "mqtt://[::1]:1883" {
		t.Errorf("IPv6 URL = %v", u)
	}
}

func TestNewValidates(t *testing.T) {
	_, err := New(Options{Config: config.MQTT{Host: "h", Port: 1, TLSEnabled: true, TLSCA: "/nonexistent"}})
	if err == nil {
		t.Fatal("bad TLS config accepted")
	}
}
