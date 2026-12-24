package pipeline

import (
	"context"
	"testing"
	"time"

	"iot/internal/command"
	commandapp "iot/internal/command/application"
	"iot/internal/device"
)

type dispatchPublisher struct {
	publish func(context.Context, command.Record) error
}

func (p dispatchPublisher) PublishCommand(ctx context.Context, c command.Record) error {
	return p.publish(ctx, c)
}

func TestSlowPublishDoesNotBlockOtherDevices(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "other", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	create := func(id string) command.Record {
		c, err := s.CreateCommandWithKey(ctx, "t", id, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := create("d")
	next := create("d")
	release := make(chan struct{})
	seen := make(chan string, 3)
	d := commandapp.NewDispatcher(s, dispatchPublisher{publish: func(ctx context.Context, c command.Record) error {
		seen <- c.ID
		if c.ID == first.ID {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}, time.Minute)
	d.PollInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); d.Run(ctx, nil) }()
	defer func() { cancel(); <-done }()
	expect := func(id string) {
		t.Helper()
		select {
		case got := <-seen:
			if got != id {
				t.Fatalf("expected %s, got %s", id, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("publish stalled: %s", id)
		}
	}
	expect(first.ID)
	expect(create("other").ID)
	close(release)
	expect(next.ID)
}
