package command_test

import (
	"errors"
	"testing"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
)

func TestTransitions(t *testing.T) {
	for _, tc := range []struct {
		change command.Transition
		from   []contracts.CommandStatus
		to     contracts.CommandStatus
		event  string
	}{
		{command.Publish, []contracts.CommandStatus{"created"}, "published", "published"},
		{command.Deliver, []contracts.CommandStatus{"created", "published"}, "sent", "delivered"},
		{command.Requeue, []contracts.CommandStatus{"created", "published"}, "created", "requeued"},
		{command.Expire, []contracts.CommandStatus{"created", "published"}, "expired", "expired"},
		{command.FailDispatch, []contracts.CommandStatus{"created", "published"}, "failed", "failed"},
		{command.AbandonDelivery, []contracts.CommandStatus{"created", "published"}, "timeout", "timeout"},
		{command.Timeout, []contracts.CommandStatus{"sent"}, "timeout", "timeout"},
	} {
		rule := tc.change.Rule()
		if rule.To != tc.to || rule.Event != tc.event || len(rule.From) != len(tc.from) {
			t.Fatalf("transition %v: %+v", tc.change, rule)
		}
		for _, from := range tc.from {
			if !rule.Allows(from) {
				t.Errorf("%s cannot transition from %s", rule.Event, from)
			}
		}
	}
}

func TestFirstResult(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	future := now.Add(time.Minute)
	for _, status := range []contracts.CommandStatus{"created", "published", "sent", "failed", "expired", "timeout"} {
		if _, err := (command.Observation{Status: status, ObservedAt: now}).FirstResult("acked"); !errors.Is(err, command.ErrAcknowledgementConflict) {
			t.Fatalf("accepted %s without delivery: %v", status, err)
		}
	}
	for _, status := range []contracts.CommandStatus{"expired", "failed", "acked"} {
		if _, err := (command.Observation{Status: status, Attempts: 1, ObservedAt: now}).FirstResult("acked"); !errors.Is(err, command.ErrAcknowledgementConflict) {
			t.Fatalf("accepted first ACK in terminal state %s: %v", status, err)
		}
	}
	for _, tc := range []struct {
		status                   contracts.CommandStatus
		expires, lease, deadline time.Time
		result                   contracts.CommandStatus
		want                     command.Decision
	}{
		{"created", future, now, now, "acked", command.Decision{Status: "acked", Event: "acked"}},
		{"published", now, future, now, "failed", command.Decision{Status: "failed", Event: "failed"}},
		{"published", now, now, now, "acked", command.Decision{Status: "timeout", Before: "timeout", Reason: "delivery_unknown", Event: "late_ack"}},
		{"sent", now, now, future, "acked", command.Decision{Status: "acked", Event: "acked"}},
		{"sent", future, now, now, "failed", command.Decision{Status: "timeout", Before: "timeout", Reason: "ack_deadline_elapsed", Event: "late_ack"}},
		{"timeout", now, now, now, "acked", command.Decision{Status: "timeout", Event: "late_ack"}},
	} {
		obs := command.Observation{Status: tc.status, Attempts: 1, ObservedAt: now, ExpiresAt: tc.expires, LeaseUntil: tc.lease, DeadlineAt: tc.deadline}
		if got, err := obs.FirstResult(tc.result); err != nil || got != tc.want {
			t.Errorf("%+v: got %+v err=%v want %+v", obs, got, err, tc.want)
		}
	}
}

func TestLocalDeadlineIgnoresClockSkew(t *testing.T) {
	start := time.Now()
	for _, skew := range []time.Duration{-45 * time.Second, 45 * time.Second} {
		observed := start.UTC().Add(skew)
		for _, remaining := range []time.Duration{-time.Second, 0, 15 * time.Second} {
			until := command.LocalDeadline(start, observed, observed.Add(remaining))
			if until.Sub(start) != remaining {
				t.Errorf("skew=%s: got %s, want %s", skew, until.Sub(start), remaining)
			}
		}
	}
}
