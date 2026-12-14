package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"iot/internal/contracts"
)

func (s *PostgresStore) RecordTelemetryContext(ctx context.Context, env contracts.Envelope) (TelemetryRecord, error) {
	return s.PersistTelemetryContext(ctx, TelemetryRecord{
		MsgID: env.MsgID, TenantID: env.TenantID, DeviceID: env.DeviceID, Ts: env.Ts,
		Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload, ReceivedAt: time.Now().UTC(),
	})
}

// RestoreTelemetryContext preserves the server receive time from a trusted
// Kafka record. Public ingress stamps its own time via RecordTelemetryContext.
func (s *PostgresStore) RestoreTelemetryContext(ctx context.Context, rec TelemetryRecord) (TelemetryRecord, error) {
	if err := rec.validateRecoveryFields(); err != nil {
		return TelemetryRecord{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	stored, err := readTelemetryReceipt(ctx, s.db, rec)
	if err == nil {
		return stored, ErrDuplicateTelemetry
	}
	if err != sql.ErrNoRows {
		return TelemetryRecord{}, err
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
			return TelemetryRecord{}, lookupErr
		}
	}
	return stored, err
}

func readTelemetryReceipt(ctx context.Context, query rowQuerier, rec TelemetryRecord) (TelemetryRecord, error) {
	var stored TelemetryRecord
	var payload []byte
	if err := query.QueryRowContext(ctx, `SELECT msg_id, tenant_id, device_id, ts, type, version, payload, received_at, backfill, tdengine_written
			FROM telemetry_records WHERE msg_id = $1 AND tenant_id = $2 AND device_id = $3`,
		rec.MsgID, rec.TenantID, rec.DeviceID).
		Scan(&stored.MsgID, &stored.TenantID, &stored.DeviceID, &stored.Ts, &stored.Type, &stored.Version, &payload, &stored.ReceivedAt, &stored.Backfill, &stored.TDengineWritten); err != nil {
		return TelemetryRecord{}, err
	}
	stored.Payload = json.RawMessage(payload)
	return stored, nil
}

// PersistTelemetryContext stores a sample with the receive time set by the server.
func (s *PostgresStore) PersistTelemetryContext(ctx context.Context, rec TelemetryRecord) (TelemetryRecord, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if err := contracts.ValidateTelemetryPayload(rec.Payload); err != nil {
		return TelemetryRecord{}, err
	}
	rec.TDengineWritten = false
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return TelemetryRecord{}, err
	}
	defer tx.Rollback()
	product, version, err := requireDevice(ctx, tx, rec.TenantID, rec.DeviceID)
	if err != nil {
		return TelemetryRecord{}, err
	}
	// A message ID has one terminal outcome even if concurrent senders reuse it
	// with different payloads. Lock only this identity, across both result tables.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text,$3::text)::text,0))`, rec.TenantID, rec.DeviceID, rec.MsgID); err != nil {
		return TelemetryRecord{}, err
	}
	model, err := lookupProductModel(ctx, tx, rec.TenantID, product, version)
	if err != nil {
		return TelemetryRecord{}, err
	}
	measurements, err := model.Measurements(rec.Payload)
	if err != nil {
		return rejectModelSample(ctx, tx, rec, err.Error())
	}
	// Recheck the actual normalized bytes as a defense against differences in
	// PostgreSQL representation; the preflight estimate already bounds DB work.
	var normalized []byte
	if err := tx.QueryRowContext(ctx, `SELECT $1::jsonb`, []byte(rec.Payload)).Scan(&normalized); err != nil {
		return TelemetryRecord{}, err
	}
	if err := contracts.ValidateTelemetryPayload(normalized); err != nil {
		return TelemetryRecord{}, err
	}
	rec.Payload = normalized
	now := time.Now().UTC()
	res, err := tx.ExecContext(ctx, `INSERT INTO telemetry_records (msg_id, tenant_id, device_id, ts, type, version, payload, received_at,backfill)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9 WHERE NOT EXISTS (SELECT 1 FROM telemetry_rejections WHERE tenant_id=$2 AND device_id=$3 AND msg_id=$1)
		ON CONFLICT (msg_id, tenant_id, device_id) DO NOTHING`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Ts, rec.Type, rec.Version, normalized, rec.ReceivedAt, rec.Backfill)
	if err != nil {
		return TelemetryRecord{}, err
	}
	inserted, _ := res.RowsAffected()
	if inserted == 0 {
		stored, err := readTelemetryReceipt(ctx, tx, rec)
		if errors.Is(err, sql.ErrNoRows) {
			return TelemetryRecord{}, errTelemetryRejected
		}
		if err != nil {
			return TelemetryRecord{}, err
		}
		return stored, ErrDuplicateTelemetry
	}
	// Historical samples contribute to history and sink compensation only.
	if rec.Backfill {
		return rec, tx.Commit()
	}
	if measurements != nil {
		if err := evaluateFleetSample(ctx, tx, rec, product, version, measurements); err != nil {
			return TelemetryRecord{}, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO device_state (tenant_id, device_id, connected, last_seen_at, last_msg_id, updated_at)
		VALUES ($1,$2,true,$3,$4,$5)
		ON CONFLICT (tenant_id, device_id) DO UPDATE SET connected = true,
		last_seen_at = EXCLUDED.last_seen_at, last_msg_id = EXCLUDED.last_msg_id,
		updated_at = GREATEST(device_state.updated_at, EXCLUDED.updated_at)
		WHERE device_state.last_seen_at IS NULL OR device_state.last_seen_at < EXCLUDED.last_seen_at`,
		rec.TenantID, rec.DeviceID, rec.ReceivedAt, rec.MsgID, now)
	if err != nil {
		return TelemetryRecord{}, err
	}
	if len(measurements) > 0 {
		if err := updateLatestMeasurements(ctx, tx, rec, measurements); err != nil {
			return TelemetryRecord{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return TelemetryRecord{}, err
	}
	return rec, nil
}

// MarkTelemetryTDengineWrittenContext records that the telemetry row was persisted to
// TDengine, so a later DLQ replay does not write it twice.
func (s *PostgresStore) MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	_, err := s.db.ExecContext(ctx, `UPDATE telemetry_records SET tdengine_written = TRUE, compensation_until=NULL WHERE msg_id = $1 AND tenant_id = $2 AND device_id = $3`,
		msgID, tenantID, deviceID)
	return err
}

// Claim only the prefix fitting the byte budget. Materialize IDs and sizes,
// so PostgreSQL never returns an oversized page to the worker.
func (s *PostgresStore) ClaimUnwrittenTelemetry(ctx context.Context, olderThan time.Time, afterID int64, tenantIDs []string, limit int) ([]TelemetryRecord, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	const payloadBudget = 8 << 20
	limit = min(limit, tdengineCompensateBatch)
	if limit < 1 {
		return nil, afterID, nil
	}
	query := `WITH candidates AS (
 SELECT id,payload_bytes AS bytes FROM telemetry_records WHERE NOT tdengine_written AND received_at <= $1 AND id > $2
 AND (compensation_until IS NULL OR compensation_until<=statement_timestamp())
 AND (coalesce(cardinality($4::text[]),0)=0 OR tenant_id=ANY($4))
 ORDER BY id LIMIT $3 FOR UPDATE SKIP LOCKED
 ), budgeted AS (
 SELECT id,sum(bytes) OVER (ORDER BY id) AS total FROM candidates
 ), claimed AS (
 UPDATE telemetry_records r SET compensation_until=statement_timestamp()+interval '2 minutes'
 FROM budgeted c WHERE r.id=c.id AND c.total<=$5 RETURNING r.*
 ) SELECT id,msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill FROM claimed ORDER BY id`
	args := []any{olderThan, afterID, limit, tenantIDs, payloadBudget}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, afterID, err
	}
	defer rows.Close()
	var out []TelemetryRecord
	cursor := afterID
	for rows.Next() {
		var rec TelemetryRecord
		var payload []byte
		if err := rows.Scan(&cursor, &rec.MsgID, &rec.TenantID, &rec.DeviceID, &rec.Ts, &rec.Type, &rec.Version, &payload, &rec.ReceivedAt, &rec.Backfill); err != nil {
			return nil, afterID, err
		}
		rec.Payload = json.RawMessage(payload)
		out = append(out, rec)
	}
	return out, cursor, rows.Err()
}

func (s *PostgresStore) ListTelemetryPageContext(ctx context.Context, page PageRequest) ([]TelemetryRecord, string, error) {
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
	var out []TelemetryRecord
	for rows.Next() {
		var rec TelemetryRecord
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
func updateLatestMeasurements(ctx context.Context, tx *sql.Tx, rec TelemetryRecord, values map[string]float64) error {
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
