// Package command owns command lifecycle decisions. Storage applies the rules
// under row locks and fences each write with its dispatch or delivery lease.
package command

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"iot/internal/contracts"
)

type Transition uint8

const (
	Publish Transition = iota
	Deliver
	Requeue
	FailDispatch
	Expire
	AbandonDelivery
	Timeout
)

// A Rule describes an atomic state change and its corresponding audit event.
// An unconfirmed delivery can time out without ever entering sent.
type Rule struct {
	From  []contracts.CommandStatus
	To    contracts.CommandStatus
	Event string
}

func (t Transition) Rule() Rule {
	pending := []contracts.CommandStatus{contracts.CommandStatusCreated, contracts.CommandStatusPublished}
	switch t {
	case Publish:
		return Rule{[]contracts.CommandStatus{contracts.CommandStatusCreated}, contracts.CommandStatusPublished, "published"}
	case Deliver:
		// The worker may receive the Kafka record before Publish commits.
		return Rule{pending, contracts.CommandStatusSent, "delivered"}
	case Requeue:
		return Rule{pending, contracts.CommandStatusCreated, "requeued"}
	case FailDispatch:
		return Rule{pending, contracts.CommandStatusFailed, "failed"}
	case Expire:
		return Rule{pending, contracts.CommandStatusExpired, "expired"}
	case AbandonDelivery:
		return Rule{pending, contracts.CommandStatusTimeout, "timeout"}
	case Timeout:
		return Rule{[]contracts.CommandStatus{contracts.CommandStatusSent}, contracts.CommandStatusTimeout, "timeout"}
	default:
		panic("unknown command transition")
	}
}

func (t Transition) Reason() string {
	switch t {
	case Expire:
		return "dispatch_window_elapsed"
	case AbandonDelivery:
		return "delivery_unknown"
	case Timeout:
		return "ack_deadline_elapsed"
	default:
		return ""
	}
}

// TimeoutReason distinguishes a missing broker confirmation from a missing
// device ACK. Only a confirmed publish sets the independent ACK deadline.
func TimeoutReason(status contracts.CommandStatus, deadline time.Time) string {
	if status != contracts.CommandStatusTimeout {
		return ""
	}
	if deadline.IsZero() {
		return AbandonDelivery.Reason()
	}
	return Timeout.Reason()
}

func (r Rule) Allows(status contracts.CommandStatus) bool {
	return slices.Contains(r.From, status)
}

var ErrAcknowledgementConflict = errors.New("command acknowledgement conflict")

// Observation is captured by the locking read. A live delivery lease may still
// produce a broker confirmation after the dispatch window closes.
type Observation struct {
	Status                                        contracts.CommandStatus
	Attempts                                      int
	Abandoned                                     bool
	ObservedAt, ExpiresAt, LeaseUntil, DeadlineAt time.Time
}

type Decision struct {
	Status contracts.CommandStatus
	Reason string // audit reason when the ACK itself finalizes the timeout
	Before string // deadline event to record before a late ACK, if not already swept
	Event  string
}

// FirstResult accepts a fast result even before the broker confirmation is
// committed, but never before a worker actually reserved a delivery attempt.
// Duplicate results are checked by storage using JSONB equality.
func (o Observation) FirstResult(result contracts.CommandStatus) (Decision, error) {
	if o.Attempts <= 0 {
		return Decision{}, fmt.Errorf("%w: delivery not attempted", ErrAcknowledgementConflict)
	}
	if result != contracts.CommandStatusAcked && result != contracts.CommandStatusFailed {
		return Decision{}, fmt.Errorf("%w: invalid device result", ErrAcknowledgementConflict)
	}
	switch {
	case Expire.Rule().Allows(o.Status):
		if o.Abandoned || !o.ObservedAt.Before(o.ExpiresAt) && !o.ObservedAt.Before(o.LeaseUntil) {
			rule := AbandonDelivery.Rule()
			return Decision{Status: rule.To, Before: rule.Event, Reason: AbandonDelivery.Reason(), Event: "late_ack"}, nil
		}
	case Timeout.Rule().Allows(o.Status):
		if !o.ObservedAt.Before(o.DeadlineAt) {
			rule := Timeout.Rule()
			return Decision{Status: rule.To, Before: rule.Event, Reason: Timeout.Reason(), Event: "late_ack"}, nil
		}
	case o.Status == contracts.CommandStatusTimeout, o.Status == contracts.CommandStatusExpired, o.Status == contracts.CommandStatusFailed:
		return Decision{Status: o.Status, Event: "late_ack"}, nil
	default:
		return Decision{}, fmt.Errorf("%w: unexpected command state", ErrAcknowledgementConflict)
	}
	return Decision{Status: result, Event: string(result)}, nil
}

// LocalDeadline projects a database window onto the process monotonic clock.
// Anchor it before the query so time in transit can only shorten the window.
func LocalDeadline(started, observed, deadline time.Time) time.Time {
	return started.Add(deadline.Sub(observed))
}
