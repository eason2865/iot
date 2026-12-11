package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/contracts"
)

func (s *PostgresStore) RecordTelemetryContext(ctx context.Context, env contracts.Envelope) (TelemetryRecord, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.insertTelemetry(ctx, TelemetryRecord{
		MsgID: env.MsgID, TenantID: env.TenantID, DeviceID: env.DeviceID, Ts: env.Ts,
		Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload, ReceivedAt: time.Now().UTC(),
	})
}

// RestoreTelemetryContext preserves the server receive time from a trusted
// Kafka record. Public ingress stamps its own time via RecordTelemetryContext.
func (s *PostgresStore) RestoreTelemetryContext(ctx context.Context, rec TelemetryRecord) (TelemetryRecord, error) {
	if rec.ReceivedAt.IsZero() {
		return TelemetryRecord{}, fmt.Errorf("%w: original receive time is required", contracts.ErrInvalidEnvelope)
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
	stored, err = s.insertTelemetry(ctx, rec)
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

func (s *PostgresStore) insertTelemetry(ctx context.Context, rec TelemetryRecord) (TelemetryRecord, error) {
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
	model, err := lookupProductModel(ctx, tx, rec.TenantID, product, version)
	if err != nil {
		return TelemetryRecord{}, err
	}
	measurements, err := model.Measurements(rec.Payload)
	if err != nil {
		return TelemetryRecord{}, fmt.Errorf("%w: %v", contracts.ErrInvalidEnvelope, err)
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
	payloadBytes, err := json.Marshal(rec.Payload)
	if err != nil {
		return TelemetryRecord{}, err
	}
	now := time.Now().UTC()
	res, err := tx.ExecContext(ctx, `INSERT INTO telemetry_records (msg_id, tenant_id, device_id, ts, type, version, payload, received_at,backfill)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (msg_id, tenant_id, device_id) DO NOTHING`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Ts, rec.Type, rec.Version, payloadBytes, rec.ReceivedAt, rec.Backfill)
	if err != nil {
		return TelemetryRecord{}, err
	}
	inserted, _ := res.RowsAffected()
	if inserted == 0 {
		stored, err := readTelemetryReceipt(ctx, tx, rec)
		if err != nil {
			return TelemetryRecord{}, err
		}
		return stored, ErrDuplicateTelemetry
	}
	// Historical samples contribute to history and sink compensation only.
	if rec.Backfill {
		return rec, tx.Commit()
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
	if measurements != nil {
		if err := evaluateFleetSample(ctx, tx, rec, product, version, measurements); err != nil {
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

// ClaimUnwrittenTelemetry leases a bounded page. The ingest contract limits
// each JSONB payload, so the page also has a conservative byte ceiling.
func (s *PostgresStore) ClaimUnwrittenTelemetry(ctx context.Context, olderThan time.Time, afterID int64, tenantIDs []string, limit int) ([]TelemetryRecord, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	const payloadBudget = 8 << 20
	limit = min(limit, payloadBudget/contracts.MaxTelemetryPayloadBytes)
	if limit < 1 {
		return nil, afterID, nil
	}
	query := `WITH candidates AS (
 SELECT id FROM telemetry_records WHERE NOT tdengine_written AND received_at <= $1 AND id > $2
 AND (compensation_until IS NULL OR compensation_until<=statement_timestamp())
 AND (coalesce(cardinality($4::text[]),0)=0 OR tenant_id=ANY($4))
 ORDER BY id LIMIT $3 FOR UPDATE SKIP LOCKED
 ), claimed AS (
 UPDATE telemetry_records r SET compensation_until=statement_timestamp()+interval '2 minutes'
 FROM candidates c WHERE r.id=c.id RETURNING r.*
 ) SELECT id,msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill FROM claimed ORDER BY id`
	args := []any{olderThan, afterID, limit, tenantIDs}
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

// TelemetryReceipts returns committed message IDs for one authenticated device.
func (s *PostgresStore) TelemetryReceipts(ctx context.Context, tenant, device string, ids []string) ([]string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT msg_id FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND msg_id=ANY($3::text[])`, tenant, device, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		found = append(found, id)
	}
	return found, rows.Err()
}
