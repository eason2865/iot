package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func testDownlink(client mqtt.Client) *commandDownlink {
	d := new(commandDownlink)
	d.current.Store(&commandSession{client: client, done: make(chan struct{})})
	return d
}

type delayedPUBACK struct {
	mqtt.Token
	published chan struct{}
	release   chan struct{}
}

func (t delayedPUBACK) WaitTimeout(time.Duration) bool {
	close(t.published)
	<-t.release
	return false
}

type delayedPublisher struct {
	commandTraceMQTT
	token delayedPUBACK
}

func (c delayedPublisher) Publish(string, byte, bool, any) mqtt.Token { return c.token }

func TestDownlinkRechecksSubscriptionAfterAdmission(t *testing.T) {
	client := new(reconnectClient)
	client.connected.Store(true)
	w := Worker{mqtt: commandTraceMQTT{}, downlink: testDownlink(client)}
	w.readiness.confirm(w.readiness.reset())
	if !w.downlinkReady() {
		t.Fatal("expected admission before the subscription was lost")
	}
	w.readiness.reset()
	if err := w.publishMQTTCommand(t.Context(), "cmd", "command", nil); err == nil || client.calls.Load() != 0 {
		t.Fatalf("published after losing subscriptions: calls=%d err=%v", client.calls.Load(), err)
	}
}

func TestDelayedPublishCannotRetireReplacement(t *testing.T) {
	token := delayedPUBACK{published: make(chan struct{}), release: make(chan struct{})}
	w := Worker{mqtt: commandTraceMQTT{}, downlink: testDownlink(delayedPublisher{token: token})}
	w.readiness.confirm(w.readiness.reset())
	old := w.downlink.current.Load()
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() { done <- w.publishMQTTCommand(ctx, "cmd", "command", nil) }()
	select {
	case <-token.published:
	case <-ctx.Done():
		t.Fatal("publish did not start")
	}
	old.retire()
	if w.CheckReady(ctx) == nil || !w.readiness.ready() {
		t.Fatal("a retired publisher must block admission without dropping subscriptions")
	}
	w.downlink.current.Store(testDownlink(commandTraceMQTT{}).current.Load())
	close(token.release)
	select {
	case err := <-done:
		if !errors.Is(err, errCommandPublishUnconfirmed) || w.CheckReady(ctx) != nil {
			t.Fatalf("stale publish error=%v ready=%v", err, w.downlinkReady())
		}
	case <-ctx.Done():
		t.Fatal("late publish did not finish")
	}
}
