package telemetry

import (
	"errors"
	"fmt"
	"time"

	"iot/internal/contracts"
)

var ErrDuplicate = errors.New("duplicate telemetry message")

// ErrArchived is a successful duplicate receipt with no raw record to publish.
var ErrArchived = fmt.Errorf("%w: raw record archived", ErrDuplicate)
var ErrRejected = fmt.Errorf("%w: permanently rejected telemetry", contracts.ErrInvalidEnvelope)

var ErrDeviceUnavailable = errors.New("telemetry device unavailable")

type Outcome uint8

const (
	Stored    Outcome = iota + 1
	Duplicate         // An online receipt can repair a missed Kafka publication.
	Archived          // Acknowledge only. The sink completed before raw eviction.
	Denied            // No active device at ingress. Never publish a recovery event.
	Rejected          // A permanent model rejection was committed.
	Invalid           // Invalid envelope, suitable for quarantine.
	Retry             // Retry this exact record while the recovery sink is offline.
	Recover           // Forward to recovery without another local attempt.
)

type Admission struct {
	Outcome Outcome
	Record  Record
	Err     error
}

func FromEnvelope(env contracts.Envelope) Record {
	return Record{MsgID: env.MsgID, TenantID: env.TenantID, DeviceID: env.DeviceID, Ts: env.Ts,
		Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload}
}

// HistoryOnly preserves a sample without claiming evidence of device liveness.
func HistoryOnly(rec Record, cause error) Admission {
	rec.ReceivedAt, rec.Backfill, rec.ActivationVersion = time.Now().UTC(), true, 0
	if err := contracts.ValidateTelemetryTime(rec.Ts, rec.ReceivedAt); err != nil {
		return Admission{Outcome: Invalid, Err: err}
	}
	outcome := Recover
	if cause != nil {
		outcome = Retry
	}
	return Admission{Outcome: outcome, Record: rec, Err: cause}
}

// AfterWrite uses the authoritative receipt on duplicate delivery and retains
// the original activation and receive time when another attempt is required.
func AfterWrite(rec, stored Record, err error) Admission {
	switch {
	case err == nil:
		return Admission{Outcome: Stored, Record: stored}
	case errors.Is(err, ErrArchived):
		return Admission{Outcome: Archived, Err: err}
	case errors.Is(err, ErrDuplicate):
		return Admission{Outcome: Duplicate, Record: stored, Err: err}
	case errors.Is(err, ErrRejected):
		return Admission{Outcome: Rejected, Err: err}
	case errors.Is(err, contracts.ErrInvalidEnvelope):
		return Admission{Outcome: Invalid, Err: err}
	case errors.Is(err, ErrDeviceUnavailable):
		// The device changed after the snapshot. Recovery can still find
		// an earlier receipt or preserve history from the old activation.
		return Admission{Outcome: Recover, Record: rec, Err: err}
	default:
		return Admission{Outcome: Retry, Record: rec, Err: err}
	}
}
