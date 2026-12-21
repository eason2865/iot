package telemetry

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"iot/internal/contracts"
)

var ErrDeviceUnavailable = errors.New("telemetry device unavailable")

type Outcome uint8

const (
	Stored Outcome = iota + 1
	Duplicate
	Denied   // No active device at ingress. Never publish a recovery event.
	Rejected // A permanent model rejection was committed.
	Invalid  // Invalid envelope, suitable for quarantine.
	Retry    // Retry this exact record while the recovery sink is offline.
	Recover  // Forward to recovery without another local attempt.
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

// WriteSample commits the receipt and all dependent business changes together.
// The caller rolls back on every path that did not commit.
type WriteSample func(context.Context, *sql.Tx, Record) (Record, error)

// Admit uses a single pool checkout. Under READ COMMITTED the initial read
// captures the activation before the subsequent locking read can block.
func Admit(ctx context.Context, db *sql.DB, rec Record, save WriteSample) Admission {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		if rec.ReceivedAt.IsZero() {
			return HistoryOnly(rec, err)
		}
		return Admission{Outcome: Retry, Record: rec, Err: err}
	}
	defer tx.Rollback()
	return admit(ctx, tx, rec, save)
}

func admit(ctx context.Context, tx *sql.Tx, rec Record, save WriteSample) Admission {
	if rec.ReceivedAt.IsZero() {
		err := tx.QueryRowContext(ctx, `SELECT statement_timestamp(),activation_version FROM devices
 WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>''`, rec.TenantID, rec.DeviceID).Scan(&rec.ReceivedAt, &rec.ActivationVersion)
		if errors.Is(err, sql.ErrNoRows) {
			return Admission{Outcome: Denied, Err: ErrDeviceUnavailable}
		}
		if err != nil {
			return HistoryOnly(rec, err)
		}
	}
	if err := contracts.ValidateTelemetryTime(rec.Ts, rec.ReceivedAt); err != nil {
		return Admission{Outcome: Invalid, Err: err}
	}
	stored, err := save(ctx, tx, rec)
	switch {
	case err == nil:
		return Admission{Outcome: Stored, Record: stored}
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

// Restore processes a trusted Kafka event. A durable receipt wins even if the
// device was retired while the event was waiting for its identity lock.
func Restore(ctx context.Context, db *sql.DB, rec Record, save WriteSample) (Record, error) {
	if err := rec.ValidateRecoveryFields(); err != nil {
		return Record{}, err
	}
	stored, err := ReadReceipt(ctx, db, rec)
	if err == nil {
		return stored, ErrDuplicate
	}
	if err != sql.ErrNoRows {
		return Record{}, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Record{}, err
	}
	defer tx.Rollback()
	stored, err = save(ctx, tx, rec)
	// Ingress may commit a receipt and retire the device between our initial
	// lookup and acquiring the device lock. That receipt still needs delivery.
	if errors.Is(err, ErrDeviceUnavailable) {
		// Use the same connection and a fresh READ COMMITTED snapshot.
		receipt, lookupErr := ReadReceipt(ctx, tx, rec)
		if lookupErr == nil {
			return receipt, ErrDuplicate
		}
		if lookupErr != sql.ErrNoRows {
			return Record{}, lookupErr
		}
	}
	return stored, err
}
