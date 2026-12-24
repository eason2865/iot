package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/readmodel"
	"iot/internal/telemetry"
)

func ListPage(ctx context.Context, db *sql.DB, page readmodel.PageRequest) ([]telemetry.Record, string, error) {
	page, err := readmodel.NormalizeListRequest(page, "telemetry")
	if err != nil {
		return nil, "", err
	}
	afterAt, afterID, err := readmodel.DecodePageCursor(page, "telemetry")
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
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`SELECT msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill
 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2
 AND ($3::bigint IS NULL OR ts >= $3) AND ($4::bigint IS NULL OR ts < $4)
 AND ($5='' OR type=$5) AND ($6::bigint IS NULL OR (ts,msg_id) %s ($6,$7))
 ORDER BY ts %s,msg_id %s LIMIT $8`, operator, direction, direction), page.TenantID, page.DeviceID, startMillis, endMillis, page.Type, afterMillis, afterID, page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	next := ""
	var budget readmodel.PageBudget
	var out []telemetry.Record
	for rows.Next() {
		var rec telemetry.Record
		var payload []byte
		if err := rows.Scan(&rec.MsgID, &rec.TenantID, &rec.DeviceID, &rec.Ts, &rec.Type, &rec.Version, &payload, &rec.ReceivedAt, &rec.Backfill); err != nil {
			return nil, "", err
		}
		rec.Payload = json.RawMessage(payload)
		stored := len(rec.MsgID) + len(rec.TenantID) + len(rec.DeviceID) + len(rec.Type) + len(rec.Version) + len(rec.Payload)
		accepted, err := budget.Accept(readmodel.ListBytes(rec, stored), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = readmodel.EncodePageCursor(page, "telemetry", time.UnixMilli(last.Ts), last.MsgID)
			break
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}
