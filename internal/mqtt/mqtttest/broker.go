// Package mqtttest provides an in-process MQTT broker (mochi-mqtt) that
// records every message, for tests.
package mqtttest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
)

// Message is one message the broker routed.
type Message struct {
	Topic   string
	Payload string
	At      time.Time
}

// broker is an in-process MQTT broker that records every published message.
type Broker struct {
	t    *testing.T
	Addr string
	srv  *mochi.Server

	mu   sync.Mutex
	cond *sync.Cond
	msgs []Message
}

// FreeAddr returns a free local TCP address.
func FreeAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// Start starts a broker on addr ("" picks a free port). users, if
// non-nil, maps usernames to passwords; otherwise anyone may connect.
func Start(t *testing.T, addr string, users map[string]string) *Broker {
	t.Helper()
	if addr == "" {
		addr = FreeAddr(t)
	}
	b := &Broker{t: t, Addr: addr}
	b.cond = sync.NewCond(&b.mu)
	b.Restart(users)
	t.Cleanup(b.Stop)
	return b
}

// Restart starts the broker again on the same address (after Kill/Stop).
func (b *Broker) Restart(users map[string]string) {
	b.t.Helper()
	srv := mochi.New(&mochi.Options{InlineClient: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if users == nil {
		if err := srv.AddHook(new(auth.AllowHook), nil); err != nil {
			b.t.Fatal(err)
		}
	} else {
		var rules auth.AuthRules
		for u, p := range users {
			rules = append(rules, auth.AuthRule{Username: auth.RString(u), Password: auth.RString(p), Allow: true})
		}
		if err := srv.AddHook(new(auth.Hook), &auth.Options{Ledger: &auth.Ledger{Auth: rules}}); err != nil {
			b.t.Fatal(err)
		}
	}
	// Record before listening: a client that connects the moment the
	// listener opens (a publisher retrying every few ms) publishes discovery
	// at once, which a later subscription would miss.
	err := srv.Subscribe("#", 1, func(_ *mochi.Client, _ packets.Subscription, pk packets.Packet) {
		// mochi's inline client also sees its own $SYS statistics, which a
		// real "#" subscriber would not (MQTT 4.7.2). Ignore them.
		if strings.HasPrefix(pk.TopicName, "$") {
			return
		}
		b.mu.Lock()
		b.msgs = append(b.msgs, Message{pk.TopicName, string(pk.Payload), time.Now()})
		b.cond.Broadcast()
		b.mu.Unlock()
	})
	if err != nil {
		b.t.Fatal(err)
	}
	if err := srv.AddListener(listeners.NewTCP(listeners.Config{ID: "tcp", Address: b.Addr})); err != nil {
		b.t.Fatal(err)
	}
	if err := srv.Serve(); err != nil {
		b.t.Fatal(err)
	}
	b.mu.Lock()
	b.srv = srv
	b.mu.Unlock()
}

// Stop waits for clients to finish disconnecting, then closes the broker.
// Used by Cleanup, after the publisher has stopped.
func (b *Broker) Stop() { b.close(true) }

// Kill closes the broker immediately, with clients still connected, as a
// crash or restart would.
func (b *Broker) Kill() { b.close(false) }

// close works around a mochi v2.7.9 deadlock: Server.Close ->
// Clients.GetByListener takes the clients RLock and calls Len(), which takes
// it again. A client disconnecting at that moment (Delete waits for the
// write lock) deadlocks both. Waiting for disconnects to finish first avoids
// the window; the deadline turns any remaining hang into a test failure.
func (b *Broker) close(waitIdle bool) {
	b.mu.Lock()
	srv := b.srv
	b.srv = nil
	b.mu.Unlock()
	if srv == nil {
		return
	}
	if waitIdle {
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if len(srv.Clients.GetAll()) <= 1 { // only the inline client left
				break
			}
		}
	}
	done := make(chan struct{})
	go func() {
		_ = srv.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		b.t.Error("broker Close hung (mochi clients lock deadlock?)")
	}
}

// Publish publishes a message from the broker itself (QoS 1, not retained).
func (b *Broker) Publish(topic, payload string) {
	b.t.Helper()
	if err := b.srv.Publish(topic, []byte(payload), false, 1); err != nil {
		b.t.Fatal(err)
	}
}

// WaitFor blocks until match has accepted n messages (counted from index
// from), and returns all matching messages so far.
func (b *Broker) WaitFor(from, n int, match func(Message) bool) []Message {
	b.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	timer := time.AfterFunc(10*time.Second, func() { b.mu.Lock(); b.cond.Broadcast(); b.mu.Unlock() })
	defer timer.Stop()

	b.mu.Lock()
	defer b.mu.Unlock()
	for {
		var got []Message
		for _, m := range b.msgs[from:] {
			if match(m) {
				got = append(got, m)
			}
		}
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			b.t.Fatalf("timed out waiting for %d messages, have %d; all messages:\n%s", n, len(got), b.Dump())
		}
		b.cond.Wait()
	}
}

// Count returns how many messages were recorded.
func (b *Broker) Count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.msgs)
}

// All returns every recorded message.
func (b *Broker) All() []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Message(nil), b.msgs...)
}

// Dump formats every recorded message, for failure output.
func (b *Broker) Dump() string {
	var sb strings.Builder
	for _, m := range b.msgs {
		fmt.Fprintf(&sb, "  %s %s\n", m.Topic, m.Payload)
	}
	return sb.String()
}

// Topic matches messages on a topic.
func Topic(name string) func(Message) bool {
	return func(m Message) bool { return m.Topic == name }
}

// Payload matches messages with a topic and payload.
func Payload(topicName, p string) func(Message) bool {
	return func(m Message) bool { return m.Topic == topicName && m.Payload == p }
}
