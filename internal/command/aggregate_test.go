package command

import (
	"errors"
	"testing"
	"time"

	"iot/internal/contracts"
)

func TestCreationWindow(t *testing.T) {
	for _, ttl := range []int32{-1, 0, 1, 86400, 86401} {
		c, err := NewCreation("t", "d", "request", nil, &ttl)
		if ttl < 1 || ttl > 86400 {
			if !errors.Is(err, contracts.ErrInvalidPayload) {
				t.Fatalf("ttl=%d: %v", ttl, err)
			}
		} else if err != nil || c.TTLSeconds() != ttl {
			t.Fatalf("ttl=%d: %+v %v", ttl, c, err)
		}
	}
	c, err := NewCreation("t", "d", "request", nil, nil)
	if err != nil || c.TTLSeconds() != 300 || string(c.Initial("id").Payload) != "{}" {
		t.Fatal(c, err)
	}
}

func TestCommandProtectsFirstResult(t *testing.T) {
	now := time.Now().UTC()
	c := Restore(Record{TenantID: "t", DeviceID: "d", Status: contracts.CommandStatusSent, DeadlineAt: now}, Observation{Attempts: 1, ObservedAt: now})
	result := contracts.CommandResult{Status: contracts.CommandStatusAcked}
	if _, err := c.Acknowledge("t", "other", result, false); !errors.Is(err, contracts.ErrNotFound) || c.Snapshot().Result != nil {
		t.Fatal(err)
	}
	d, err := c.Acknowledge("t", "d", result, false)
	if err != nil || d.Before != "timeout" || d.Event != "late_ack" || c.Snapshot().Status != contracts.CommandStatusTimeout {
		t.Fatal(d, err)
	}
	if again, err := c.Acknowledge("t", "d", result, true); err != nil || again.Event != "" {
		t.Fatal(again, err)
	}
	result.Status = contracts.CommandStatusFailed
	if _, err := c.Acknowledge("t", "d", result, false); !errors.Is(err, ErrAcknowledgementConflict) || c.Snapshot().Result.Status != contracts.CommandStatusAcked {
		t.Fatal(err)
	}
}

func TestCommandPayloadOwnership(t *testing.T) {
	const payload, result = `{"x":1}`, `{"y":2}`
	raw := []byte(payload)
	input, err := NewCreation("t", "d", "key", raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw[5] = '0'
	row := input.Initial("id")
	row.Payload[5] = '9'
	if string(input.Payload) != payload {
		t.Errorf("creation changed: %s", input.Payload)
	}
	row.Payload = []byte(payload)
	row.Status = contracts.CommandStatusSent
	now := time.Now()
	row.DeadlineAt = now.Add(time.Minute)
	cmd := Restore(row, Observation{Attempts: 1, ObservedAt: now})
	row.Payload[5] = '0'
	ack := contracts.CommandResult{Status: contracts.CommandStatusAcked, Payload: []byte(result)}
	if _, err := cmd.Acknowledge("t", "d", ack, false); err != nil {
		t.Fatal(err)
	}
	ack.Payload[5] = '0'
	check := func(c Command) {
		t.Helper()
		got := c.Snapshot()
		if string(got.Payload) != payload || got.Result == nil || got.Result.Status != contracts.CommandStatusAcked || string(got.Result.Payload) != result {
			t.Errorf("unexpected snapshot: %s %+v", got.Payload, got.Result)
		}
	}
	check(cmd)
	snap := cmd.Snapshot()
	restored := Restore(snap, Observation{})
	snap.Payload[5], snap.Result.Payload[5], snap.Result.Status = '3', '4', contracts.CommandStatusFailed
	check(cmd)
	check(restored)
}
