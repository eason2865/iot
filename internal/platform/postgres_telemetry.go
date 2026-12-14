package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"iot/internal/alarm"

	"iot/internal/telemetry"

	"iot/internal/contracts"
)

func (s *PostgresStore) RecordTelemetryContext(ctx context.Context, env contracts.Envelope) (telemetry.Record, error) {
	return s.PersistTelemetryContext(ctx, telemetry.Record{
		MsgID: env.MsgID, TenantID: env.TenantID, DeviceID: env.DeviceID, Ts: env.Ts,
		Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload, ReceivedAt: time.Now().UTC(),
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
	stored, err := readTelemetryReceipt(ctx, s.db, rec)
	if err == nil {
		return stored, ErrDuplicateTelemetry
	}
	if err != sql.ErrNoRows {
		return telemetry.Record{}, err
	}
	stored, err = s.PersistTelemetryContext(ctx, rec)
	// Ingress may commit a receipt and retire the device between our initial
	// lookup and acquiring the device lock. That receipt still needs delivery.
	if IsNotFound(err) {
		receipt, lookupErr := readTelemetryReceipt(ctx, s.db, rec)
		if lookupErr == nil {
			return receipt, ErrDuplicateTelemetry
		}
		if lookupErr != sql.ErrNoRows {
			return telemetry.Record{}, lookupErr
		}
	}
	return stored, err
}

func readTelemetryReceipt(ctx context.Context, query rowQuerier, rec telemetry.Record) (telemetry.Record, error) {
	var stored telemetry.Record
	var payload []byte
	if err := query.QueryRowContext(ctx, `SELECT msg_id, tenant_id, device_id, ts, type, version, payload, received_at, backfill, tdengine_written
			FROM telemetry_records WHERE msg_id = $1 AND tenant_id = $2 AND device_id = $3`,
		rec.MsgID, rec.TenantID, rec.DeviceID).
		Scan(&stored.MsgID, &stored.TenantID, &stored.DeviceID, &stored.Ts, &stored.Type, &stored.Version, &payload, &stored.ReceivedAt, &stored.Backfill, &stored.TDengineWritten); err != nil {
		return telemetry.Record{}, err
	}
	stored.Payload = json.RawMessage(payload)
	return stored, nil
}

// PersistTelemetryContext stores a sample with the receive time set by the server.
func (s *PostgresStore) PersistTelemetryContext(ctx context.Context, rec telemetry.Record) (telemetry.Record, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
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
		return rejectModelSample(ctx, tx, rec, err.Error())
	}
	stored, err := insertTelemetryReceipt(ctx, tx, rec)
	if err != nil {
		return stored, err
	}
	// Replaying data from a previous activation must not resurrect live state.
	if !stored.Backfill && (!d.reactivatedAt.Valid || !stored.ReceivedAt.Before(d.reactivatedAt.Time)) {
		if err := applyLiveSample(ctx, tx, stored, d, measurements); err != nil {
			return telemetry.Record{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return telemetry.Record{}, err
	}
	return stored, nil
}

func insertTelemetryReceipt(ctx context.Context, tx *sql.Tx, rec telemetry.Record) (telemetry.Record, error) {
	// Recheck the actual normalized bytes as a defense against differences in
	// PostgreSQL representation; the preflight estimate already bounds DB work.
	var normalized []byte
	if err := tx.QueryRowContext(ctx, `SELECT $1::jsonb`, []byte(rec.Payload)).Scan(&normalized); err != nil {
		return telemetry.Record{}, err
	}
	if err := contracts.ValidateTelemetryPayload(normalized); err != nil {
		return telemetry.Record{}, err
	}
	rec.Payload = normalized
	res, err := tx.ExecContext(ctx, `INSERT INTO telemetry_records (msg_id, tenant_id, device_id, ts, type, version, payload, received_at,backfill)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9 WHERE NOT EXISTS (SELECT 1 FROM telemetry_rejections WHERE tenant_id=$2 AND device_id=$3 AND msg_id=$1)
		ON CONFLICT (msg_id, tenant_id, device_id) DO NOTHING`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Ts, rec.Type, rec.Version, normalized, rec.ReceivedAt, rec.Backfill)
	if err != nil {
		return telemetry.Record{}, err
	}
	inserted, _ := res.RowsAffected()
	if inserted == 0 {
		stored, err := readTelemetryReceipt(ctx, tx, rec)
		if errors.Is(err, sql.ErrNoRows) {
			return telemetry.Record{}, errTelemetryRejected
		}
		if err != nil {
			return telemetry.Record{}, err
		}
		return stored, ErrDuplicateTelemetry
	}
	return rec, nil
}

func applyLiveSample(ctx context.Context, tx *sql.Tx, rec telemetry.Record, d activeDevice, measurements map[string]float64) error {
	if measurements != nil {
		if err := alarm.EvaluateSample(ctx, tx, rec, d.product, d.version, measurements); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO device_state (tenant_id, device_id, connected, last_seen_at, last_msg_id, updated_at)
		VALUES ($1,$2,true,$3,$4,$5)
		ON CONFLICT (tenant_id, device_id) DO UPDATE SET connected = true,
		last_seen_at = EXCLUDED.last_seen_at, last_msg_id = EXCLUDED.last_msg_id,
		updated_at = GREATEST(device_state.updated_at, EXCLUDED.updated_at)
		WHERE device_state.last_seen_at IS NULL OR device_state.last_seen_at < EXCLUDED.last_seen_at`,
		rec.TenantID, rec.DeviceID, rec.ReceivedAt, rec.MsgID, time.Now().UTC())
	if err != nil {
		return err
	}
	if len(measurements) > 0 {
		if err := updateLatestMeasurements(ctx, tx, rec, measurements); err != nil {
			return err
		}
	}
	return nil
}

func (s *PostgresStore) MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetry.MarkWritten(ctx, s.db, msgID, tenantID, deviceID)
}

func (s *PostgresStore) ClaimUnwrittenTelemetry(ctx context.Context, olderThan time.Time, afterID int64, tenantIDs []string, limit int) ([]telemetry.Record, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetry.ClaimUnwritten(ctx, s.db, olderThan, afterID, tenantIDs, limit)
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

// The inbox insert, latest measurements and alarm evaluation share one transaction.
// Sorting the source rows gives concurrent batches the same metric lock order.
func updateLatestMeasurements(ctx context.Context, tx *sql.Tx, rec telemetry.Record, values map[string]float64) error {
	data, err := json.Marshal(values)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO device_metric_latest (tenant_id,device_id,metric,value,received_at,msg_id)
		SELECT $1,$2,key,value::double precision,$3,$4 FROM jsonb_each_text($5::jsonb) ORDER BY key
		ON CONFLICT (tenant_id,device_id,metric) DO UPDATE SET
			value=EXCLUDED.value,received_at=EXCLUDED.received_at,msg_id=EXCLUDED.msg_id
		WHERE (device_metric_latest.received_at,device_metric_latest.msg_id)<(EXCLUDED.received_at,EXCLUDED.msg_id)`,
		rec.TenantID, rec.DeviceID, rec.ReceivedAt, rec.MsgID, data)
	return err
}
