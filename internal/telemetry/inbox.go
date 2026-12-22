package telemetry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"iot/internal/contracts"
)

var ErrDuplicate = errors.New("duplicate telemetry message")
var ErrRejected = fmt.Errorf("%w: permanently rejected telemetry", contracts.ErrInvalidEnvelope)

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Use the authoritative receipt clock for partition pruning. Replays may
// supply another timestamp for the same identity, even in another month.
func ReadReceipt(ctx context.Context, query rowQuerier, rec Record) (Record, error) {
	var stored Record
	var payload, points []byte
	if err := query.QueryRowContext(ctx, `SELECT msg_id, tenant_id, device_id, ts, type, version, payload, received_at, backfill, activation_version, tdengine_written, COALESCE(tdengine_rejection,''), tdengine_dlq_sent, model_version, measurements,id
			FROM telemetry_records WHERE msg_id = $1 AND tenant_id = $2 AND device_id = $3
			AND received_at = (SELECT received_at FROM telemetry_receipts
				WHERE tenant_id=$2 AND device_id=$3 AND msg_id=$1 AND archived_at IS NULL)`,
		rec.MsgID, rec.TenantID, rec.DeviceID).
		Scan(&stored.MsgID, &stored.TenantID, &stored.DeviceID, &stored.Ts, &stored.Type, &stored.Version, &payload, &stored.ReceivedAt, &stored.Backfill, &stored.ActivationVersion, &stored.TDengineWritten, &stored.Rejection, &stored.DeadLetterSent, &stored.ModelVersion, &points, &stored.ReceiptID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			var at time.Time
			err = query.QueryRowContext(ctx, `SELECT received_at FROM telemetry_receipts WHERE tenant_id=$1 AND device_id=$2 AND msg_id=$3 AND archived_at IS NOT NULL`, rec.TenantID, rec.DeviceID, rec.MsgID).Scan(&at)
			if err == nil {
				return Record{TenantID: rec.TenantID, DeviceID: rec.DeviceID, MsgID: rec.MsgID, ReceivedAt: at, SinkState: SinkState{TDengineWritten: true}}, nil
			}
		}
		return Record{}, err
	}
	if err := json.Unmarshal(points, &stored.Measurements); err != nil {
		return Record{}, err
	}
	stored.Payload = json.RawMessage(payload)
	return stored, nil
}

func InsertReceipt(ctx context.Context, tx *sql.Tx, rec Record) (Record, error) {
	points, err := json.Marshal(rec.Measurements)
	if err != nil {
		return Record{}, err
	}
	var normalized []byte
	err = tx.QueryRowContext(ctx, `INSERT INTO telemetry_records (msg_id, tenant_id, device_id, ts, type, version, payload, received_at,backfill,activation_version,model_version,measurements)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12 WHERE NOT EXISTS (SELECT 1 FROM telemetry_rejections WHERE tenant_id=$2 AND device_id=$3 AND msg_id=$1)
		AND NOT EXISTS (SELECT 1 FROM telemetry_receipts WHERE tenant_id=$2 AND device_id=$3 AND msg_id=$1) RETURNING id,payload`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Ts, rec.Type, rec.Version, []byte(rec.Payload), rec.ReceivedAt, rec.Backfill, rec.ActivationVersion, rec.ModelVersion, points).Scan(&rec.ReceiptID, &normalized)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Record{}, err
	}
	if errors.Is(err, sql.ErrNoRows) {
		stored, err := ReadReceipt(ctx, tx, rec)
		if errors.Is(err, sql.ErrNoRows) {
			return Record{}, ErrRejected
		}
		if err != nil {
			return Record{}, err
		}
		return stored, ErrDuplicate
	}
	// Check the stored JSONB representation before commit. RETURNING avoids
	// a separate normalization query and gives retries the same payload bytes.
	rec.Payload = normalized
	if err := contracts.ValidateTelemetryPayload(rec.Payload); err != nil {
		return Record{}, err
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
	return Record{}, nil
}

// The newest sample per metric may differ from the newest device sample.
// Update both independently, even if the device clock did not advance.
func ApplyLiveSamples(ctx context.Context, tx *sql.Tx, records ...Record) error {
	points := make([]string, len(records))
	for i, rec := range records {
		points[i] = "{}"
		if len(rec.Measurements) != 0 {
			data, err := json.Marshal(rec.Measurements)
			if err != nil {
				return err
			}
			points[i] = string(data)
		}
	}
	// All devices are distinct. Acquire locks in a deterministic order.
	_, err := tx.ExecContext(ctx, `WITH inputs AS MATERIALIZED (
        SELECT * FROM unnest($1::timestamptz[],$2::text[],$3::text[],$4::text[],$5::text[])
            AS b(stamp,tenant,device,msg,points)
    ), seen AS (
        INSERT INTO device_state (tenant_id, device_id, connected, last_seen_at, last_msg_id, updated_at)
        SELECT tenant,device,true,stamp,msg,statement_timestamp() FROM inputs ORDER BY tenant,device
        ON CONFLICT (tenant_id, device_id) DO UPDATE SET connected = true,
            last_seen_at = EXCLUDED.last_seen_at, last_msg_id = EXCLUDED.last_msg_id,
            updated_at = GREATEST(device_state.updated_at, EXCLUDED.updated_at)
        WHERE device_state.last_seen_at IS NULL OR device_state.last_seen_at < EXCLUDED.last_seen_at
        RETURNING 1
    )
    INSERT INTO device_metric_latest (tenant_id,device_id,metric,value,received_at,msg_id)
        SELECT tenant,device,key,value::double precision,stamp,msg
        FROM inputs CROSS JOIN LATERAL jsonb_each_text(points::jsonb)
        CROSS JOIN (SELECT count(*) FROM seen) barrier ORDER BY tenant,device,key
        ON CONFLICT (tenant_id,device_id,metric) DO UPDATE SET
            value=EXCLUDED.value,received_at=EXCLUDED.received_at,msg_id=EXCLUDED.msg_id
        WHERE (device_metric_latest.received_at,device_metric_latest.msg_id)<(EXCLUDED.received_at,EXCLUDED.msg_id)`,
		append(receiptArgs(records)[:4], points)...)
	return err
}

type DeviceBinding struct {
	Product           string
	ModelVersion      int
	ActivationVersion int64
}

// LockSample takes the device lock before the message lock in one round trip.
// Check for prior receipts in a separate statement: its snapshot must include
// any transaction that finished while we waited for the advisory lock.
func LockSample(ctx context.Context, tx *sql.Tx, rec Record) (DeviceBinding, error) {
	var d DeviceBinding
	var ignored any
	err := tx.QueryRowContext(ctx, `WITH active AS MATERIALIZED (
 SELECT product_id,model_version,activation_version FROM devices
 WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>'' FOR SHARE
 )
 SELECT product_id,model_version,activation_version,
 pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text,$3::text)::text,0))
 FROM active`, rec.TenantID, rec.DeviceID, rec.MsgID).Scan(&d.Product, &d.ModelVersion, &d.ActivationVersion, &ignored)
	if errors.Is(err, sql.ErrNoRows) {
		return DeviceBinding{}, ErrDeviceUnavailable
	}
	return d, err
}
