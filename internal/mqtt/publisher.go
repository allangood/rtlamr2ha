// Package mqtt publishes readings to an MQTT broker for Home Assistant, with
// the topics and discovery behavior of rtlamr2mqtt (see internal/ha).
//
// Behavior, each item learned from a bug in rtlamr2mqtt:
//   - Last will: the broker publishes "offline" to <base>/status if the
//     connection drops uncleanly; a clean shutdown publishes it explicitly.
//   - On every (re)connect: discovery for all meters, then "online", then
//     resubscribe to Home Assistant's status topic.
//   - When Home Assistant announces "online" (it restarted), discovery is
//     re-sent after HAOnlineDelay: Home Assistant drops discovery it receives
//     before it is ready.
//   - Discovery is also re-sent every discovery_interval, covering Home
//     Assistant and the broker restarting together (the "online" is missed).
//   - "online" is published before each state update.
//
// New in rtlamr2ha: for meters with expire_after, the last state is re-sent
// every expire_after/2. Identical repeats are deduplicated upstream, so
// without this a meter whose value does not change (a water meter at night)
// would turn "unavailable".
//
// When the broker came from the Home Assistant Supervisor (Options.Lookup),
// the Supervisor is asked again before every reconnection attempt.
// Reinstalling the Mosquitto add-on gives its "addons" user a new password,
// and another broker add-on has another host; rtlamr2ha never exits, so
// without this it would retry the stale broker forever (rtlamr2mqtt PR #485).
//
// Readings received while disconnected wait for the reconnection (the
// pipeline's bounded queue drops the oldest if that takes long).
package mqtt

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"

	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/ha"
	"github.com/allangood/rtlamr2ha/internal/meter"
)

// Defaults for Options.
const (
	DefaultHAOnlineDelay = 2 * time.Second
	DefaultRetryDelay    = 5 * time.Second // as rtlamr2mqtt
	keepAlive            = 30              // seconds
	shutdownTimeout      = 5 * time.Second
	publishTimeout       = 10 * time.Second
	maxFailures          = 3 // publish attempts per reading on a healthy-looking connection
)

// Options configure a Publisher.
type Options struct {
	Config  config.MQTT
	Meters  []config.Meter
	Version string
	Logger  *slog.Logger // nil: slog.Default()

	HAOnlineDelay time.Duration // DefaultHAOnlineDelay when 0
	RetryDelay    time.Duration // between connection attempts; DefaultRetryDelay when 0
	ClientID      string        // random "rtlamr2ha-xxxxxxxx" when empty

	// Lookup, when set, is asked where the broker is before every
	// reconnection attempt (not the first connection: Config already holds
	// a fresh answer). On error the last known broker is tried.
	Lookup func(context.Context) (Broker, error)
}

// Broker is where to connect, as the Supervisor reports it.
type Broker struct {
	Host           string
	Port           int
	User, Password string
	TLS            bool
}

// lookupTimeout bounds one Lookup call.
const lookupTimeout = 10 * time.Second

// Publisher publishes readings and discovery to the broker.
type Publisher struct {
	opts   Options
	log    *slog.Logger
	url    *url.URL
	tls    *tls.Config
	meters map[string]config.Meter // by ID

	// Current broker, replaced by Lookup; read by autopaho's goroutine.
	broker        atomic.Pointer[Broker]
	dialed        atomic.Bool // the first connection attempt happened
	lookupFailing atomic.Bool // the last Lookup failed (logged once per streak)

	// Connection state from autopaho callbacks. All publishing happens on
	// Run's goroutine, which announces each new connection (generation)
	// before publishing anything else on it.
	connUp    chan struct{} // signalled on every (re)connection
	haOnline  chan struct{}
	connected atomic.Bool
	gen       atomic.Uint64 // incremented on every (re)connection
	announced uint64        // generation last announced; Run's goroutine only

	cm       *autopaho.ConnectionManager                // owned by Run's goroutine
	cmShared atomic.Pointer[autopaho.ConnectionManager] // cm, for other goroutines (tests)
	last     map[string]sent                            // last state per meter, for expire_after refresh

	// failPublish, when set (tests only), is consulted before each publish;
	// an error makes the publish fail as a dying connection would.
	failPublish func(topic string) error
}

type sent struct {
	payload []byte
	at      time.Time
}

// New validates the options and returns a Publisher.
func New(opts Options) (*Publisher, error) {
	tlsCfg, err := tlsConfig(opts.Config)
	if err != nil {
		return nil, err
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.HAOnlineDelay == 0 {
		opts.HAOnlineDelay = DefaultHAOnlineDelay
	}
	if opts.RetryDelay == 0 {
		opts.RetryDelay = DefaultRetryDelay
	}
	if opts.ClientID == "" {
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		opts.ClientID = "rtlamr2ha-" + hex.EncodeToString(b)
	}
	p := &Publisher{
		opts:     opts,
		log:      opts.Logger,
		url:      brokerURL(opts.Config),
		tls:      tlsCfg,
		meters:   map[string]config.Meter{},
		connUp:   make(chan struct{}, 1),
		haOnline: make(chan struct{}, 1),
		last:     map[string]sent{},
	}
	for _, m := range opts.Meters {
		p.meters[m.ID] = m
	}
	c := opts.Config
	p.broker.Store(&Broker{Host: c.Host, Port: c.Port, User: c.User, Password: c.Password, TLS: c.TLSEnabled})
	return p, nil
}

// Run connects and publishes until ctx is cancelled or readings is closed
// (after publishing what it holds). Either way it publishes "offline" and
// disconnects cleanly before returning.
func (p *Publisher) Run(ctx context.Context, readings <-chan meter.Reading) error {
	cfg := p.opts.Config
	// autopaho stops when its context ends; keep it alive until the clean
	// disconnect below.
	connCtx, stopConn := context.WithCancel(context.WithoutCancel(ctx))
	defer stopConn()

	cc := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{p.url},
		TlsCfg:                        p.tls,
		KeepAlive:                     keepAlive,
		CleanStartOnInitialConnection: true,
		SessionExpiryInterval:         0,
		// Constant delay between attempts, none before the first one.
		ReconnectBackoff: autopaho.NewConstantBackoff(p.opts.RetryDelay),
		ConnectTimeout:   10 * time.Second,
		ConnectUsername:  cfg.User,
		ConnectPassword:  []byte(cfg.Password),
		WillMessage: &paho.WillMessage{
			Topic: ha.StatusTopic(cfg.BaseTopic), Payload: []byte(ha.Offline), QoS: 1,
		},
		OnConnectionUp: func(*autopaho.ConnectionManager, *paho.Connack) {
			p.gen.Add(1)
			p.connected.Store(true)
			signal(p.connUp)
		},
		OnConnectionDown: func() bool {
			p.connected.Store(false)
			p.log.Warn("MQTT connection lost, reconnecting", slog.Duration("retry_every", p.opts.RetryDelay))
			return true
		},
		OnConnectError: func(err error) {
			p.log.Warn("cannot connect to MQTT broker", slog.String("broker", p.addr()),
				slog.Any("error", err), slog.Duration("retry_in", p.opts.RetryDelay))
		},
		ClientConfig: paho.ClientConfig{
			ClientID: p.opts.ClientID,
			OnPublishReceived: []func(paho.PublishReceived) (bool, error){
				func(pr paho.PublishReceived) (bool, error) {
					if pr.Packet.Topic == cfg.HAStatusTopic {
						status := string(pr.Packet.Payload)
						p.log.Info("Home Assistant status", slog.String("status", status))
						if status == ha.Online {
							signal(p.haOnline)
						}
					}
					return true, nil
				},
			},
		},
	}
	if p.opts.Lookup != nil {
		// The broker can change between attempts: dial it and log in
		// with whatever the last lookup returned.
		cc.AttemptConnection = p.dial
		cc.ConnectPacketBuilder = func(cp *paho.Connect, _ *url.URL) (*paho.Connect, error) {
			b := p.broker.Load()
			cp.Username, cp.UsernameFlag = b.User, b.User != ""
			cp.Password, cp.PasswordFlag = []byte(b.Password), b.Password != ""
			return cp, nil
		}
	}
	cm, err := autopaho.NewConnection(connCtx, cc)
	if err != nil {
		return fmt.Errorf("mqtt: %w", err)
	}
	p.cm = cm
	p.cmShared.Store(cm)

	err = p.loop(ctx, readings)
	p.shutdown()
	return err
}

func (p *Publisher) loop(ctx context.Context, readings <-chan meter.Reading) error {
	var discovery <-chan time.Time
	if d := p.opts.Config.DiscoveryInterval; d > 0 {
		t := time.NewTicker(d)
		defer t.Stop()
		discovery = t.C
	}
	var refresh <-chan time.Time
	if d := p.refreshPeriod(); d > 0 {
		t := time.NewTicker(d)
		defer t.Stop()
		refresh = t.C
	}
	rediscover := make(chan struct{}, 1)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-p.connUp:
			p.ensureAnnounced(ctx)
		case <-p.haOnline:
			time.AfterFunc(p.opts.HAOnlineDelay, func() { signal(rediscover) })
		case <-rediscover:
			if p.ensureAnnounced(ctx) {
				p.announce(ctx)
			}
		case <-discovery:
			if p.ensureAnnounced(ctx) {
				p.log.Debug("periodic discovery")
				p.announce(ctx)
			}
		case <-refresh:
			p.refresh(ctx)
		case r, ok := <-readings:
			if !ok {
				return nil
			}
			p.publishReading(ctx, r)
		}
	}
}

// ensureAnnounced announces a new connection (discovery, online, Home
// Assistant status subscription) once, before anything else is published on
// it. It reports whether the connection is up.
//
// autopaho's AwaitConnection is not used for this: it returns before
// OnConnectionUp runs (so a reading could precede discovery), and it keeps
// returning during a connection's teardown.
func (p *Publisher) ensureAnnounced(ctx context.Context) bool {
	if !p.connected.Load() {
		return false
	}
	if g := p.gen.Load(); g != p.announced {
		p.announced = g
		p.onConnect(ctx)
	}
	return true
}

// waitAnnounced blocks until a connection is up and announced, or ctx ends.
func (p *Publisher) waitAnnounced(ctx context.Context) bool {
	for !p.ensureAnnounced(ctx) {
		select {
		case <-ctx.Done():
			return false
		case <-p.connUp:
		}
	}
	return true
}

// onConnect runs once per (re)connection.
func (p *Publisher) onConnect(ctx context.Context) {
	p.log.Info("connected to MQTT broker", slog.String("broker", p.addr()))
	p.announce(ctx)
	sctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	_, err := p.cm.Subscribe(sctx, &paho.Subscribe{
		Subscriptions: []paho.SubscribeOptions{{Topic: p.opts.Config.HAStatusTopic, QoS: 1}},
	})
	if err != nil {
		p.log.Warn("cannot subscribe to Home Assistant status", slog.Any("error", err))
	}
}

// announce publishes discovery for every meter, then "online".
func (p *Publisher) announce(ctx context.Context) {
	cfg := p.opts.Config
	for _, m := range p.opts.Meters {
		payload, err := ha.DiscoveryPayload(cfg.BaseTopic, m, p.opts.Version)
		if err != nil {
			p.log.Error("cannot build discovery payload", slog.String("meter_id", m.ID), slog.Any("error", err))
			continue
		}
		p.publish(ctx, ha.DiscoveryTopic(cfg.HAAutodiscoveryTopic, m.ID), payload)
	}
	p.publish(ctx, ha.StatusTopic(cfg.BaseTopic), []byte(ha.Online))
}

// publishReading waits for a connection (announcing first if it is new),
// then publishes online, state and attributes.
func (p *Publisher) publishReading(ctx context.Context, r meter.Reading) {
	m, ok := p.meters[r.MeterID]
	if !ok {
		p.log.Warn("reading for an unconfigured meter", slog.String("meter_id", r.MeterID))
		return
	}
	state, err := ha.StatePayload(r, m.Format)
	if err != nil {
		p.log.Error("cannot build state payload", slog.String("meter_id", r.MeterID), slog.Any("error", err))
		return
	}
	attrs, err := ha.AttributesPayload(r)
	if err != nil {
		p.log.Error("cannot build attributes payload", slog.String("meter_id", r.MeterID), slog.Any("error", err))
		return
	}

	// Waiting for a (re)connection does not count as a failure: a reading
	// waits out a broker restart. Only failures on a connection that looks
	// healthy count, so a broker that keeps rejecting it cannot stall the
	// queue forever.
	cfg := p.opts.Config
	for failures := 0; failures < maxFailures; {
		if !p.waitAnnounced(ctx) {
			return
		}
		if p.publish(ctx, ha.StatusTopic(cfg.BaseTopic), []byte(ha.Online)) &&
			p.publish(ctx, ha.StateTopic(cfg.BaseTopic, r.MeterID), state) &&
			p.publish(ctx, ha.AttributesTopic(cfg.BaseTopic, r.MeterID), attrs) {
			p.last[r.MeterID] = sent{state, time.Now()}
			p.log.Info("published reading", slog.String("meter_id", r.MeterID),
				slog.String("reading", meter.Format(r.Consumption, m.Format)))
			return
		}
		failures++
		// The connection may be dying without autopaho knowing yet: wait for
		// a reconnection, or a pause, before trying again.
		select {
		case <-ctx.Done():
			return
		case <-p.connUp:
		case <-time.After(p.opts.RetryDelay):
		}
	}
	p.log.Warn("reading dropped: publishing kept failing", slog.String("meter_id", r.MeterID))
}

// refreshPeriod is how often refresh checks for due re-sends: a quarter of
// the shortest expire_after, or 0 if no meter has one.
func (p *Publisher) refreshPeriod() time.Duration {
	var shortest time.Duration
	for _, m := range p.opts.Meters {
		if m.ExpireAfter != nil && *m.ExpireAfter > 0 && (shortest == 0 || *m.ExpireAfter < shortest) {
			shortest = *m.ExpireAfter
		}
	}
	return shortest / 4
}

// refresh re-sends the last state of meters whose expire_after is half over.
func (p *Publisher) refresh(ctx context.Context) {
	if !p.ensureAnnounced(ctx) {
		return
	}
	now := time.Now()
	for id, s := range p.last {
		m := p.meters[id]
		if m.ExpireAfter == nil || *m.ExpireAfter <= 0 || now.Sub(s.at) < *m.ExpireAfter/2 {
			continue
		}
		if p.publish(ctx, ha.StateTopic(p.opts.Config.BaseTopic, id), s.payload) {
			p.last[id] = sent{s.payload, now}
			p.log.Debug("refreshed state for expire_after", slog.String("meter_id", id))
		}
	}
}

// publish sends one QoS 1 message, reporting success.
func (p *Publisher) publish(ctx context.Context, topic string, payload []byte) bool {
	pctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	var err error
	if p.failPublish != nil {
		err = p.failPublish(topic)
	}
	if err == nil {
		_, err = p.cm.Publish(pctx, &paho.Publish{Topic: topic, Payload: payload, QoS: 1})
	}
	if err != nil {
		if ctx.Err() == nil {
			p.log.Warn("MQTT publish failed", slog.String("topic", topic), slog.Any("error", err))
		}
		return false
	}
	return true
}

// shutdown publishes "offline" if connected and disconnects cleanly.
func (p *Publisher) shutdown() {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if p.connected.Load() {
		p.publish(ctx, ha.StatusTopic(p.opts.Config.BaseTopic), []byte(ha.Offline))
	}
	_ = p.cm.Disconnect(ctx)
	select {
	case <-p.cm.Done():
	case <-ctx.Done():
	}
}

// terminateConnectionForTest drops the connection without a DISCONNECT, as a
// network failure would.
func (p *Publisher) terminateConnectionForTest() {
	for p.cmShared.Load() == nil {
		time.Sleep(time.Millisecond)
	}
	p.cmShared.Load().TerminateConnectionForTest()
}

// addr is the current broker's host:port.
func (p *Publisher) addr() string {
	b := p.broker.Load()
	return net.JoinHostPort(b.Host, strconv.Itoa(b.Port))
}

// dial is autopaho's AttemptConnection when Lookup is set: it asks where
// the broker is (except before the first attempt), then connects there.
func (p *Publisher) dial(ctx context.Context, _ autopaho.ClientConfig, _ *url.URL) (net.Conn, error) {
	if p.dialed.Swap(true) {
		p.relookup(ctx)
	}
	b := p.broker.Load()
	addr := net.JoinHostPort(b.Host, strconv.Itoa(b.Port))
	if !b.TLS {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	cfg := p.tls
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	d := tls.Dialer{Config: cfg}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return packets.NewThreadSafeConn(conn), nil // as autopaho does for TLS
}

// relookup asks Lookup where the broker is now. A failure keeps the last
// known broker: the Supervisor may be restarting too.
func (p *Publisher) relookup(ctx context.Context) {
	lctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	b, err := p.opts.Lookup(lctx)
	if err != nil {
		if !p.lookupFailing.Swap(true) {
			p.log.Warn("cannot get the MQTT broker from the Supervisor; trying the last known one",
				slog.String("broker", p.addr()), slog.Any("error", err))
		}
		return
	}
	p.lookupFailing.Store(false)
	cur := p.broker.Load()
	if b == *cur {
		return
	}
	p.log.Info("MQTT broker changed (Supervisor)", slog.String("broker", net.JoinHostPort(b.Host, strconv.Itoa(b.Port))),
		slog.String("was", p.addr()), slog.Bool("credentials_changed", b.User != cur.User || b.Password != cur.Password),
		slog.Bool("tls", b.TLS))
	p.broker.Store(&b)
}

// signal sends to a 1-buffered channel without blocking.
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func brokerURL(c config.MQTT) *url.URL {
	scheme := "mqtt"
	if c.TLSEnabled {
		scheme = "mqtts"
	}
	return &url.URL{Scheme: scheme, Host: net.JoinHostPort(c.Host, strconv.Itoa(c.Port))}
}

// tlsConfig returns nil when TLS is off.
func tlsConfig(c config.MQTT) (*tls.Config, error) {
	if !c.TLSEnabled {
		return nil, nil
	}
	t := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: c.TLSInsecure} //nolint:gosec // user's explicit choice (tls_insecure)
	if c.TLSCA != "" {
		pem, err := os.ReadFile(c.TLSCA)
		if err != nil {
			return nil, fmt.Errorf("mqtt tls_ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("mqtt tls_ca %s: no PEM certificates found", c.TLSCA)
		}
		t.RootCAs = pool
	}
	if c.TLSCert != "" && c.TLSKeyfile != "" {
		cert, err := tls.LoadX509KeyPair(c.TLSCert, c.TLSKeyfile)
		if err != nil {
			return nil, fmt.Errorf("mqtt tls_cert/tls_keyfile: %w", err)
		}
		t.Certificates = []tls.Certificate{cert}
	}
	return t, nil
}
