package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"iot/internal/telemetry"
)

type rowQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// Both lookup and confirmation use the receipt clock to prune partitions.
func receiptArgs(records []telemetry.Record) []any {
	times := make([]time.Time, len(records))
	tenants := make([]string, len(records))
	devices := make([]string, len(records))
	messages := make([]string, len(records))
	first, last := records[0].ReceivedAt, records[0].ReceivedAt
	for i, r := range records {
		times[i] = r.ReceivedAt
		tenants[i], devices[i], messages[i] = r.TenantID, r.DeviceID, r.MsgID
		if r.ReceivedAt.Before(first) {
			first = r.ReceivedAt
		}
		if r.ReceivedAt.After(last) {
			last = r.ReceivedAt
		}
	}
	return []any{times, tenants, devices, messages, first, last}
}

// ReadPendingBatch is a read-only shortcut for notifications that still match
// a live inbox row. A miss, replay, or large payload goes through Restore,
// which also handles a different receive time and archived receipts.
func ReadPendingBatch(ctx context.Context, db rowQueryer, records []telemetry.Record) ([]telemetry.Record, error) {
	if len(records) < 2 {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, `
 SELECT r.id,r.msg_id,r.tenant_id,r.device_id,r.ts,r.type,r.version,r.payload,r.received_at,
        r.backfill,r.activation_version,r.model_version,r.measurements
 FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[]) WITH ORDINALITY AS b(ts,tenant,device,msg,seq)
 JOIN telemetry_records r ON (r.received_at,r.tenant_id,r.device_id,r.msg_id)=(b.ts,b.tenant,b.device,b.msg)
 WHERE r.received_at BETWEEN $5 AND $6
 AND b.ts = (SELECT received_at FROM telemetry_receipts
             WHERE (tenant_id,device_id,msg_id)=(b.tenant,b.device,b.msg) AND archived_at IS NULL)
 AND NOT r.tdengine_written AND r.tdengine_rejection IS NULL AND r.payload_bytes<=65536
 ORDER BY b.seq`, receiptArgs(records)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out, err := scanPending(rows, false)
	if err != nil || len(out) != len(records) {
		return nil, err
	}
	return out, nil
}

func scanPending(rows *sql.Rows, leased bool) ([]telemetry.Record, error) {
	var out []telemetry.Record
	for rows.Next() {
		var r telemetry.Record
		var payload, points []byte
		fields := []any{&r.ReceiptID, &r.MsgID, &r.TenantID, &r.DeviceID, &r.Ts, &r.Type, &r.Version, &payload, &r.ReceivedAt, &r.Backfill, &r.ActivationVersion, &r.ModelVersion, &points}
		if leased {
			fields = append(fields, &r.CompensationUntil)
		}
		if err := rows.Scan(fields...); err != nil {
			return nil, err
		}
		r.Payload = payload
		if err := json.Unmarshal(points, &r.Measurements); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
