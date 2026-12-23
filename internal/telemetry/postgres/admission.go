package postgres

import (
	"context"
	"database/sql"
	"errors"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// WriteSample commits the receipt and all dependent business changes together.
// The caller rolls back on every path that did not commit.
type WriteSample func(context.Context, *sql.Tx, telemetry.Record) (telemetry.Record, error)

// Admit uses a single pool checkout. Under READ COMMITTED the initial read
// captures the activation before the subsequent locking read can block.
func Admit(ctx context.Context, db *sql.DB, rec telemetry.Record, save WriteSample) telemetry.Admission {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		if rec.ReceivedAt.IsZero() {
			return telemetry.HistoryOnly(rec, err)
		}
		return telemetry.Admission{Outcome: telemetry.Retry, Record: rec, Err: err}
	}
	defer tx.Rollback()
	return admit(ctx, tx, rec, save)
}

func admit(ctx context.Context, tx *sql.Tx, rec telemetry.Record, save WriteSample) telemetry.Admission {
	if rec.ReceivedAt.IsZero() {
		err := tx.QueryRowContext(ctx, `SELECT statement_timestamp(),activation_version FROM devices
 WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>''`, rec.TenantID, rec.DeviceID).Scan(&rec.ReceivedAt, &rec.ActivationVersion)
		if errors.Is(err, sql.ErrNoRows) {
			return telemetry.Admission{Outcome: telemetry.Denied, Err: telemetry.ErrDeviceUnavailable}
		}
		if err != nil {
			return telemetry.HistoryOnly(rec, err)
		}
	}
	if err := contracts.ValidateTelemetryTime(rec.Ts, rec.ReceivedAt); err != nil {
		return telemetry.Admission{Outcome: telemetry.Invalid, Err: err}
	}
	stored, err := save(ctx, tx, rec)
	return telemetry.AfterWrite(rec, stored, err)
}

// Restore processes a trusted Kafka event. A durable receipt wins even if the
// device was retired while the event was waiting for its identity lock.
func Restore(ctx context.Context, db *sql.DB, rec telemetry.Record, save WriteSample) (telemetry.Record, error) {
	if err := rec.ValidateRecoveryFields(); err != nil {
		return telemetry.Record{}, err
	}
	stored, err := ReadReceipt(ctx, db, rec)
	if err == nil {
		return stored, telemetry.ErrDuplicate
	}
	if err != sql.ErrNoRows {
		return telemetry.Record{}, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return telemetry.Record{}, err
	}
	defer tx.Rollback()
	stored, err = save(ctx, tx, rec)
	// Ingress may commit a receipt and retire the device between our initial
	// lookup and acquiring the device lock. That receipt still needs delivery.
	if errors.Is(err, telemetry.ErrDeviceUnavailable) {
		// Use the same connection and a fresh READ COMMITTED snapshot.
		receipt, lookupErr := ReadReceipt(ctx, tx, rec)
		if lookupErr == nil {
			return receipt, telemetry.ErrDuplicate
		}
		if lookupErr != sql.ErrNoRows {
			return telemetry.Record{}, lookupErr
		}
	}
	return stored, err
}
