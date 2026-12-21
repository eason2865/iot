package telemetry

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

// Both live and compensation writes expose unresolved rejections here, even without a Kafka source.
const BacklogSQL = `SELECT 'tdengine',count(*),greatest(0,extract(epoch from now()-min(received_at))) FROM telemetry_records WHERE NOT tdengine_written AND tdengine_rejection IS NULL
 UNION ALL SELECT 'tdengine_rejected',count(*),greatest(0,extract(epoch from now()-min(received_at))) FROM telemetry_records WHERE tdengine_rejection IS NOT NULL`

const (
	MaxClaimSize    = 128
	maxForwardPages = 8
	headInterval    = 30 * time.Second
)

// ScanCursor periodically checks for expired leases behind the forward scan.
// A head probe never discards forward progress when older leases expire.
type ScanCursor struct {
	after    int64
	pages    int
	nextHead time.Time
}

func (c *ScanCursor) Start(now time.Time) (after int64, probe bool) {
	if c.after != 0 && (c.pages >= maxForwardPages || !now.Before(c.nextHead)) {
		return 0, true
	}
	if c.after == 0 {
		c.nextHead = now.Add(headInterval)
	}
	return c.after, false
}

// Finish returns whether the worker should continue without the idle delay.
func (c *ScanCursor) Finish(now time.Time, probe bool, next int64, empty bool) bool {
	if probe {
		c.nextHead = now.Add(headInterval)
		c.pages = 0
		return true
	}
	if empty {
		*c = ScanCursor{}
		return false
	}
	c.after = next
	c.pages++
	return true
}

// MarkWritten records that the telemetry row was persisted to
// TDengine, so a later DLQ replay does not write it twice.
func MarkWritten(ctx context.Context, db *sql.DB, records ...Record) error {
	const update = `UPDATE telemetry_records SET tdengine_written=true,tdengine_rejection=NULL,tdengine_dlq_sent=false,compensation_until=NULL`
	if len(records) == 0 {
		return nil
	}
	var result sql.Result
	var err error
	if len(records) == 1 {
		rec := records[0]
		result, err = db.ExecContext(ctx, update+`
 WHERE received_at=$1 AND id=$2 AND tenant_id=$3 AND device_id=$4 AND msg_id=$5`,
			rec.ReceivedAt, rec.ReceiptID, rec.TenantID, rec.DeviceID, rec.MsgID)
	} else {
		// Bound the partition scan even with a generic plan. Match the full
		// receipt identity, just as for a single write.
		times := make([]time.Time, len(records))
		ids := make([]int64, len(records))
		tenants := make([]string, len(records))
		devices := make([]string, len(records))
		messages := make([]string, len(records))
		first, last := records[0].ReceivedAt, records[0].ReceivedAt
		for i, r := range records {
			times[i], ids[i] = r.ReceivedAt, r.ReceiptID
			tenants[i], devices[i], messages[i] = r.TenantID, r.DeviceID, r.MsgID
			if r.ReceivedAt.Before(first) {
				first = r.ReceivedAt
			}
			if r.ReceivedAt.After(last) {
				last = r.ReceivedAt
			}
		}
		result, err = db.ExecContext(ctx, update+`
 FROM unnest($1::timestamptz[], $2::bigint[], $3::text[], $4::text[], $5::text[]) AS batch(ts,rid,tenant,device,msg)
 WHERE received_at BETWEEN $6 AND $7 AND (received_at,id,tenant_id,device_id,msg_id)=(batch.ts,batch.rid,batch.tenant,batch.device,batch.msg)`,
			times, ids, tenants, devices, messages, first, last)
	}
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(records)) {
		return sql.ErrNoRows
	}
	return err
}

// A concurrent successful write always wins over an earlier rejection.
func MarkRejected(ctx context.Context, db *sql.DB, rec Record, reason string) (SinkState, error) {
	res, err := db.ExecContext(ctx, `UPDATE telemetry_records SET tdengine_rejection=$4,tdengine_dlq_sent=false,compensation_until=NULL
 WHERE msg_id=$1 AND tenant_id=$2 AND device_id=$3 AND received_at=$5 AND id=$6 AND NOT tdengine_written AND tdengine_rejection IS NULL`,
		rec.MsgID, rec.TenantID, rec.DeviceID, reason, rec.ReceivedAt, rec.ReceiptID)
	if err != nil {
		return SinkState{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return SinkState{}, err
	}
	if n == 1 {
		return SinkState{Rejection: reason}, nil
	}
	// The other writer may already have succeeded or confirmed the quarantine.
	stored, err := ReadReceipt(ctx, db, rec)
	return stored.SinkState, err
}

// A failed DLQ publish must be retried without writing the rejected sample again.
func MarkDeadLetterSent(ctx context.Context, db *sql.DB, rec Record) error {
	_, err := db.ExecContext(ctx, `UPDATE telemetry_records SET tdengine_dlq_sent=true
 WHERE msg_id=$1 AND tenant_id=$2 AND device_id=$3 AND tdengine_rejection=$4 AND received_at=$5 AND id=$6`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Rejection, rec.ReceivedAt, rec.ReceiptID)
	return err
}

// Claim only the prefix fitting the byte budget. Materialize IDs and sizes,
// so PostgreSQL never returns an oversized page to the worker.
func ClaimUnwritten(ctx context.Context, db *sql.DB, minAge time.Duration, afterID int64, tenantIDs []string, limit int) ([]Record, int64, error) {
	const payloadBudget = 8 << 20
	limit = min(limit, MaxClaimSize)
	if limit < 1 {
		return nil, afterID, nil
	}
	query := `WITH candidates AS (
 SELECT received_at,id,payload_bytes AS bytes FROM telemetry_records WHERE NOT tdengine_written AND tdengine_rejection IS NULL AND received_at <= statement_timestamp()-$1::interval AND id > $2
 AND (compensation_until IS NULL OR compensation_until<=statement_timestamp())
 AND (coalesce(cardinality($4::text[]),0)=0 OR tenant_id=ANY($4))
 ORDER BY id LIMIT $3 FOR UPDATE SKIP LOCKED
 ), budgeted AS (
 SELECT received_at,id,sum(bytes) OVER (ORDER BY id) AS total FROM candidates
 ), claimed AS (
 UPDATE telemetry_records r SET compensation_until=statement_timestamp()+interval '2 minutes'
 FROM budgeted c WHERE (r.received_at,r.id)=(c.received_at,c.id) AND NOT r.tdengine_written AND r.tdengine_rejection IS NULL AND c.total<=$5 RETURNING r.*
 ) SELECT id,msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill,activation_version,model_version,measurements FROM claimed ORDER BY id`
	args := []any{minAge.String(), afterID, limit, tenantIDs, payloadBudget}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, afterID, err
	}
	defer rows.Close()
	var out []Record
	cursor := afterID
	for rows.Next() {
		var rec Record
		var payload, points []byte
		if err := rows.Scan(&cursor, &rec.MsgID, &rec.TenantID, &rec.DeviceID, &rec.Ts, &rec.Type, &rec.Version, &payload, &rec.ReceivedAt, &rec.Backfill, &rec.ActivationVersion, &rec.ModelVersion, &points); err != nil {
			return nil, afterID, err
		}
		if err := json.Unmarshal(points, &rec.Measurements); err != nil {
			return nil, afterID, err
		}
		rec.ReceiptID = cursor
		rec.Payload = json.RawMessage(payload)
		out = append(out, rec)
	}
	return out, cursor, rows.Err()
}
