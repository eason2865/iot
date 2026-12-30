package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"iot/internal/telemetry"
)

// Both live and compensation writes expose unresolved rejections here, even without a Kafka source.
const BacklogSQL = `SELECT q.name, q.records, greatest(0,extract(epoch from now()-q.oldest))
 FROM (
   SELECT count(*) AS pending,min(received_at) AS oldest,
          count(*) FILTER (WHERE compensation_until>now()) AS leased,
          min(received_at) FILTER (WHERE compensation_until>now()) AS oldest_leased
   FROM telemetry_records WHERE NOT tdengine_written AND tdengine_rejection IS NULL
 ) p CROSS JOIN LATERAL (VALUES ('tdengine',p.pending,p.oldest),('tdengine_leased',p.leased,p.oldest_leased)) q(name,records,oldest)
 UNION ALL SELECT 'tdengine_rejected',count(*),greatest(0,extract(epoch from now()-min(received_at))) FROM telemetry_records WHERE tdengine_rejection IS NOT NULL`

// MarkWritten records that the telemetry row was persisted to
// TDengine, so a later DLQ replay does not write it twice.
func MarkWritten(ctx context.Context, db *sql.DB, records ...telemetry.Record) error {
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
		ids := make([]int64, len(records))
		for i, r := range records {
			ids[i] = r.ReceiptID
		}
		result, err = db.ExecContext(ctx, update+`
 FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $7::bigint[]) AS batch(ts,tenant,device,msg,rid)
 WHERE received_at BETWEEN $5 AND $6 AND (received_at,id,tenant_id,device_id,msg_id)=(batch.ts,batch.rid,batch.tenant,batch.device,batch.msg)`,
			append(receiptArgs(records), ids)...)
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
func MarkRejected(ctx context.Context, db *sql.DB, rec telemetry.Record, reason string) (telemetry.SinkState, error) {
	res, err := db.ExecContext(ctx, `UPDATE telemetry_records SET tdengine_rejection=$4,tdengine_dlq_sent=false,compensation_until=NULL
 WHERE msg_id=$1 AND tenant_id=$2 AND device_id=$3 AND received_at=$5 AND id=$6 AND NOT tdengine_written AND tdengine_rejection IS NULL`,
		rec.MsgID, rec.TenantID, rec.DeviceID, reason, rec.ReceivedAt, rec.ReceiptID)
	if err != nil {
		return telemetry.SinkState{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return telemetry.SinkState{}, err
	}
	if n == 1 {
		return telemetry.SinkState{Rejection: reason}, nil
	}
	// The other writer may already have succeeded or confirmed the quarantine.
	stored, err := ReadReceipt(ctx, db, rec)
	if errors.Is(err, telemetry.ErrArchived) {
		return telemetry.SinkState{TDengineWritten: true}, nil
	}
	return stored.SinkState, err
}

// A failed DLQ publish must be retried without writing the rejected sample again.
func MarkDeadLetterSent(ctx context.Context, db *sql.DB, rec telemetry.Record) error {
	_, err := db.ExecContext(ctx, `UPDATE telemetry_records SET tdengine_dlq_sent=true
 WHERE msg_id=$1 AND tenant_id=$2 AND device_id=$3 AND tdengine_rejection=$4 AND received_at=$5 AND id=$6`,
		rec.MsgID, rec.TenantID, rec.DeviceID, rec.Rejection, rec.ReceivedAt, rec.ReceiptID)
	return err
}

// ReleaseUnattempted compares the exact database-issued lease. A late worker
// cannot clear a replacement lease or resurrect a completed receipt.
func ReleaseUnattempted(ctx context.Context, db *sql.DB, rows []telemetry.Record) error {
	if len(rows) == 0 {
		return nil
	}
	ids := make([]int64, len(rows))
	leases := make([]time.Time, len(rows))
	for i, r := range rows {
		ids[i], leases[i] = r.ReceiptID, r.CompensationUntil
	}
	_, err := db.ExecContext(ctx, `UPDATE telemetry_records r SET compensation_until=NULL
 FROM unnest($1::timestamptz[],$2::text[],$3::text[],$4::text[],$7::bigint[],$8::timestamptz[]) AS b(ts,tenant,device,msg,rid,lease)
 WHERE r.received_at BETWEEN $5 AND $6 AND NOT r.tdengine_written AND r.tdengine_rejection IS NULL
 AND (r.received_at,r.id,r.tenant_id,r.device_id,r.msg_id,r.compensation_until)=(b.ts,b.rid,b.tenant,b.device,b.msg,b.lease)`, append(receiptArgs(rows), ids, leases)...)
	return err
}

// Claim only the prefix fitting the byte budget. Materialize IDs and sizes,
// so PostgreSQL never returns an oversized page to the worker.
func ClaimUnwritten(ctx context.Context, db rowQueryer, minAge time.Duration, afterID int64, tenantIDs []string, limit int) ([]telemetry.Record, int64, error) {
	const payloadBudget = 8 << 20
	limit = min(limit, telemetry.MaxClaimSize)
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
 ) SELECT id,msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill,activation_version,model_version,measurements,compensation_until FROM claimed ORDER BY id`
	args := []any{minAge.String(), afterID, limit, tenantIDs, payloadBudget}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, afterID, err
	}
	defer rows.Close()
	out, err := scanPending(rows, true)
	if err != nil || len(out) == 0 {
		return nil, afterID, err
	}
	return out, out[len(out)-1].ReceiptID, nil
}
