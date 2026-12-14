package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/telemetry"
)

func (s *PostgresStore) RecordTelemetryContext(ctx context.Context, env contracts.Envelope) (telemetry.Record, error) {
	return s.PersistTelemetryContext(ctx, telemetry.Record{
		MsgID: env.MsgID, TenantID: env.TenantID, DeviceID: env.DeviceID, Ts: env.Ts,
		Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload,
	})
}

// RestoreTelemetryContext preserves the server receive time from a trusted
// Kafka record. Public ingress stamps its own time via RecordTelemetryContext.
func (s *PostgresStore) RestoreTelemetryContext(ctx context.Context, rec telemetry.Record) (telemetry.Record, error) {
	if err := rec.ValidateRecoveryFields(); err != nil {
		return telemetry.Record{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	stored, err := telemetry.ReadReceipt(ctx, s.db, rec)
	if err == nil {
		return stored, ErrDuplicateTelemetry
	}
	if err != sql.ErrNoRows {
		return telemetry.Record{}, err
	}
	stored, err = s.persistSample(ctx, rec)
	// Ingress may commit a receipt and retire the device between our initial
	// lookup and acquiring the device lock. That receipt still needs delivery.
	if IsNotFound(err) {
		receipt, lookupErr := telemetry.ReadReceipt(ctx, s.db, rec)
		if lookupErr == nil {
			return receipt, ErrDuplicateTelemetry
		}
		if lookupErr != sql.ErrNoRows {
			return telemetry.Record{}, lookupErr
		}
	}
	return stored, err
}

// PersistTelemetryContext captures the activation before waiting on device locks.
// Return the stamp even on failure so a retry never adopts a newer activation.
func (s *PostgresStore) PersistTelemetryContext(ctx context.Context, rec telemetry.Record) (telemetry.Record, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if rec.ReceivedAt.IsZero() {
		err := s.db.QueryRowContext(ctx, `SELECT statement_timestamp(),activation_version FROM devices
 WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>''`, rec.TenantID, rec.DeviceID).Scan(&rec.ReceivedAt, &rec.ActivationVersion)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				// An explicit denial must never acquire a replayable receive stamp.
				return telemetry.Record{}, ErrNotFound
			}
			// Without a database snapshot Kafka can preserve history, but cannot prove liveness.
			rec.ReceivedAt, rec.Backfill = time.Now().UTC(), true
			return rec, err
		}
	}
	if err := contracts.ValidateTelemetryTime(rec.Ts, rec.ReceivedAt); err != nil {
		return rec, err
	}
	stored, err := s.persistSample(ctx, rec)
	if err != nil && !IsTelemetryDuplicate(err) {
		return rec, err
	}
	return stored, err
}

func (s *PostgresStore) persistSample(ctx context.Context, rec telemetry.Record) (telemetry.Record, error) {
	if err := contracts.ValidateTelemetryPayload(rec.Payload); err != nil {
		return telemetry.Record{}, err
	}
	rec.TDengineWritten = false
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return telemetry.Record{}, err
	}
	defer tx.Rollback()
	d, err := requireDevice(ctx, tx, rec.TenantID, rec.DeviceID)
	if err != nil {
		return telemetry.Record{}, err
	}
	// A message ID has one terminal outcome even if concurrent senders reuse it
	// with different payloads. Lock only this identity, across both result tables.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text,$3::text)::text,0))`, rec.TenantID, rec.DeviceID, rec.MsgID); err != nil {
		return telemetry.Record{}, err
	}
	model, err := lookupProductModel(ctx, tx, rec.TenantID, d.product, d.version)
	if err != nil {
		return telemetry.Record{}, err
	}
	measurements, err := model.Measurements(rec.Payload)
	if err != nil {
		reason := err.Error()
		if stored, err := telemetry.RejectSample(ctx, tx, rec, reason); err != nil {
			return stored, err
		}
		if err := tx.Commit(); err != nil {
			return telemetry.Record{}, err
		}
		return telemetry.Record{}, fmt.Errorf("%w: %s", telemetry.ErrRejected, reason)
	}
	// Persist the admission decision so incident queries see only live inputs.
	rec.Backfill = !rec.AppliesToLiveState(d.activationVersion)
	stored, err := telemetry.InsertReceipt(ctx, tx, rec)
	if err != nil {
		return stored, err
	}
	// Replaying data from a previous activation must not resurrect live state.
	if !stored.Backfill {
		if measurements != nil {
			if err := alarm.EvaluateSample(ctx, tx, stored, d.product, d.version, measurements); err != nil {
				return telemetry.Record{}, err
			}
		}
		if err := telemetry.ApplyLiveSample(ctx, tx, stored, measurements); err != nil {
			return telemetry.Record{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return telemetry.Record{}, err
	}
	return stored, nil
}

func (s *PostgresStore) MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetry.MarkWritten(ctx, s.db, msgID, tenantID, deviceID)
}

func (s *PostgresStore) MarkTelemetryTDengineRejected(ctx context.Context, rec telemetry.Record, reason string) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetry.MarkRejected(ctx, s.db, rec, reason)
}

func (s *PostgresStore) ClaimUnwrittenTelemetry(ctx context.Context, minAge time.Duration, afterID int64, tenantIDs []string, limit int) ([]telemetry.Record, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetry.ClaimUnwritten(ctx, s.db, minAge, afterID, tenantIDs, limit)
}

func (s *PostgresStore) ListTelemetryPageContext(ctx context.Context, page PageRequest) ([]telemetry.Record, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := NormalizeListRequest(page, "telemetry")
	if err != nil {
		return nil, "", err
	}
	afterAt, afterID, err := decodePageCursor(page, "telemetry")
	if err != nil {
		return nil, "", err
	}
	direction, operator := "DESC", "<"
	if page.Sort == "asc" {
		direction, operator = "ASC", ">"
	}
	var afterMillis any
	if page.Cursor != "" {
		afterMillis = afterAt.UnixMilli()
	}
	var startMillis, endMillis any
	if page.HasStartTime {
		startMillis = page.StartTime.UnixMilli()
	}
	if page.HasEndTime {
		endMillis = page.EndTime.UnixMilli()
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill
 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2
 AND ($3::bigint IS NULL OR ts >= $3) AND ($4::bigint IS NULL OR ts < $4)
 AND ($5='' OR type=$5) AND ($6::bigint IS NULL OR (ts,msg_id) %s ($6,$7))
 ORDER BY ts %s,msg_id %s LIMIT $8`, operator, direction, direction), page.TenantID, page.DeviceID, startMillis, endMillis, page.Type, afterMillis, afterID, page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	next := ""
	var budget responsePageBudget
	var out []telemetry.Record
	for rows.Next() {
		var rec telemetry.Record
		var payload []byte
		if err := rows.Scan(&rec.MsgID, &rec.TenantID, &rec.DeviceID, &rec.Ts, &rec.Type, &rec.Version, &payload, &rec.ReceivedAt, &rec.Backfill); err != nil {
			return nil, "", err
		}
		rec.Payload = json.RawMessage(payload)
		accepted, err := budget.accept(telemetryListBytes(rec), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = encodePageCursor(page, "telemetry", time.UnixMilli(last.Ts), last.MsgID)
			break
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}
