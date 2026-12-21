package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/mqtt/mqtttest"
)

// supervisorFake answers broker lookups with whatever it currently holds,
// like the Supervisor's /services/mqtt.
type supervisorFake struct {
	mu     sync.Mutex
	broker Broker
	err    error
	calls  atomic.Int32
}

func (s *supervisorFake) set(b Broker, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broker, s.err = b, err
}

func (s *supervisorFake) lookup(context.Context) (Broker, error) {
	s.calls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.broker, s.err
}

func brokerAt(t *testing.T, addr, user, password string) Broker {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	return Broker{Host: host, Port: p, User: user, Password: password}
}

func TestReinstalledBrokerWithNewPasswordIsFound(t *testing.T) {
	// Reinstalling the Mosquitto add-on wipes its data: the "addons" user
	// gets a new password, which only the Supervisor knows.
	b := mqtttest.Start(t, "", map[string]string{"addons": "old"})
	sup := &supervisorFake{}
	sup.set(brokerAt(t, b.Addr, "addons", "old"), nil)
	cfg := mqttConfig(b.Addr)
	cfg.User, cfg.Password = "addons", "old"
	var logs syncBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("publisher log:\n%s", logs.String())
		}
	})
	start(t, cfg, meters, func(o *Options) {
		o.Lookup = sup.lookup
		o.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	})
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))

	b.Kill()
	sup.set(brokerAt(t, b.Addr, "addons", "new"), nil)
	from := b.Count()
	b.Restart(map[string]string{"addons": "new"})
	b.WaitFor(from, 1, mqtttest.Topic("homeassistant/device/33333333/config"))
	b.WaitFor(from, 1, mqtttest.Payload("rtlamr/status", "online"))
}

func TestReplacedBrokerAtNewAddressIsFound(t *testing.T) {
	old := mqtttest.Start(t, "", nil)
	sup := &supervisorFake{}
	sup.set(brokerAt(t, old.Addr, "", ""), nil)
	var logs syncBuffer
	start(t, mqttConfig(old.Addr), meters, func(o *Options) {
		o.Lookup = sup.lookup
		o.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	})
	old.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))

	moved := mqtttest.Start(t, "", nil)
	sup.set(brokerAt(t, moved.Addr, "", ""), nil)
	old.Kill()
	moved.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	if !strings.Contains(logs.String(), "MQTT broker changed") {
		t.Errorf("change not logged:\n%s", logs.String())
	}
}

func TestUnreachableSupervisorKeepsLastBroker(t *testing.T) {
	// During a Home Assistant restart the Supervisor may not answer, or
	// Mosquitto is not registered yet: keep trying the broker we know.
	b := mqtttest.Start(t, "", map[string]string{"addons": "pw"})
	sup := &supervisorFake{}
	sup.set(Broker{}, errors.New("400 Bad Request: service not enabled"))
	var logs syncBuffer
	cfg := mqttConfig(b.Addr)
	cfg.User, cfg.Password = "addons", "pw"
	start(t, cfg, meters, func(o *Options) {
		o.Lookup = sup.lookup
		o.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	})
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))

	b.Kill()
	time.Sleep(500 * time.Millisecond) // a few failed attempts
	from := b.Count()
	b.Restart(map[string]string{"addons": "pw"})
	b.WaitFor(from, 1, mqtttest.Payload("rtlamr/status", "online"))

	if sup.calls.Load() < 2 {
		t.Errorf("Supervisor asked %d times, want one per reconnection attempt", sup.calls.Load())
	}
	if n := strings.Count(logs.String(), "cannot get the MQTT broker from the Supervisor"); n != 1 {
		t.Errorf("lookup failure logged %d times, want once per outage:\n%s", n, logs.String())
	}
}

func TestFirstConnectionDoesNotAskAgain(t *testing.T) {
	// The broker was just looked up at startup (config.MQTT.Discover).
	b := mqtttest.Start(t, "", nil)
	sup := &supervisorFake{}
	sup.set(brokerAt(t, b.Addr, "", ""), nil)
	start(t, mqttConfig(b.Addr), meters, func(o *Options) { o.Lookup = sup.lookup })
	b.WaitFor(0, 1, mqtttest.Payload("rtlamr/status", "online"))
	if n := sup.calls.Load(); n != 0 {
		t.Errorf("Supervisor asked %d times before the first connection", n)
	}
}

// syncBuffer is a bytes.Buffer safe for a logger and a reader.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
