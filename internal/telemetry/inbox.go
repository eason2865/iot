package telemetry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"iot/internal/contracts"
)

var ErrDuplicate = errors.New("duplicate telemetry message")
var ErrRejected = fmt.Errorf("%w: permanently rejected telemetry", contracts.ErrInvalidEnvelope)

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func ReadReceipt(ctx context.Context, query rowQuerier, rec Record) (Record, error) {
	var stored Record
	var payload []byte
	if err := query.QueryRowContext(ctx, `SELECT msg_id, tenant_id, device_id, ts, type, version, payload, received_at, backfill, activation_version, tdengine_written
			FROM telemetry_records WHERE msg_id = $1 AND tenant_id = $2 AND device_id = $3`,
		rec.MsgID, rec.TenantID, rec.DeviceID).
		Scan(&stored.MsgID, &stored.TenantID, &stored.DeviceID, &stored.Ts, &stored.Type, &stored.Version, &payload, &stored.ReceivedAt, &stored.Backfill, &stored.ActivationVersion, &stored.TDengineWritten); err != nil {
		return Record{}, err
	}
	stored.Payload = json.RawMessage(payload)
	return stored, nil
}

func InsertReceipt(ctx context.Context, tx *sql.Tx, rec Record) (Record, error) {
	// Recheck the actual normalized bytes as a defense against differences in
	// PostgreSQL representation; the preflight estimate already bounds DB work.
	var normalized []byte
	if err := tx.QueryRowContext(ctx, `SELECT $1::jsonb`, []byte(rec.Payload)).Scan(&normalized); err != nil {
		return Record{}, err
	}
	if err := contracts.ValidateTelemetryPayload(normalized); err != nil {
		return Record{}, err
	}
	rec.Payload = normalized
	res, err := tx.ExecContext(ctx, `INSERT INTO telemetry_records (msg_id, tenant_id, device_id, ts, type, version, payload, received_at,backfill,activation_version)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10 WHERE NOT EXISTS (SELECT 1 FROM telemetry_rejections WHERE tenant_id=$2 AND device_id=$3 AND msg_id=$1)
		ON CONFLICT (msg_id, tenant_id, device_id) DO NOTHING`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Ts, rec.Type, rec.Version, normalized, rec.ReceivedAt, rec.Backfill, rec.ActivationVersion)
	if err != nil {
		return Record{}, err
	}
	inserted, _ := res.RowsAffected()
	if inserted == 0 {
		stored, err := ReadReceipt(ctx, tx, rec)
		if errors.Is(err, sql.ErrNoRows) {
			return Record{}, ErrRejected
		}
		if err != nil {
			return Record{}, err
		}
		return stored, ErrDuplicate
	}
	return rec, nil
}

// The caller holds the identity lock. An existing acceptance always wins.
func RejectSample(ctx context.Context, tx *sql.Tx, rec Record, reason string) (Record, error) {
	stored, lookupErr := ReadReceipt(ctx, tx, rec)
	if lookupErr == nil {
		return stored, ErrDuplicate
	}
	if !errors.Is(lookupErr, sql.ErrNoRows) {
		return Record{}, lookupErr
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO telemetry_rejections (tenant_id, device_id, msg_id, ts, received_at, payload, reason)
			VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
		rec.TenantID, rec.DeviceID, rec.MsgID, rec.Ts, rec.ReceivedAt, []byte(rec.Payload), reason); err != nil {
		return Record{}, err
	}
	if err := tx.Commit(); err != nil {
		return Record{}, err
	}
	return Record{}, fmt.Errorf("%w: %s", ErrRejected, reason)
}
func ApplyLiveSample(ctx context.Context, tx *sql.Tx, rec Record, measurements map[string]float64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO device_state (tenant_id, device_id, connected, last_seen_at, last_msg_id, updated_at)
		VALUES ($1,$2,true,$3,$4,statement_timestamp())
		ON CONFLICT (tenant_id, device_id) DO UPDATE SET connected = true,
		last_seen_at = EXCLUDED.last_seen_at, last_msg_id = EXCLUDED.last_msg_id,
		updated_at = GREATEST(device_state.updated_at, EXCLUDED.updated_at)
		WHERE device_state.last_seen_at IS NULL OR device_state.last_seen_at < EXCLUDED.last_seen_at`,
		rec.TenantID, rec.DeviceID, rec.ReceivedAt, rec.MsgID)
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

// The inbox insert, latest measurements and alarm evaluation share one transaction.
// Sorting the source rows gives concurrent batches the same metric lock order.
func updateLatestMeasurements(ctx context.Context, tx *sql.Tx, rec Record, values map[string]float64) error {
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
