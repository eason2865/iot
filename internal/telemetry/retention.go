package telemetry

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

type ArchiveSink interface {
	Archive(ctx context.Context, key string, f *os.File, hash string, size int64) error
}

// ArchiveBatch locks only completed samples. The object name is content-addressed:
// a crash after upload can retry without overwriting a previously verified object.
func ArchiveBatch(ctx context.Context, db *sql.DB, sink ArchiveSink, days int) (int, error) {
	if days < 7 {
		return 0, errors.New("raw retention must be at least 7 days")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	// Lock the actual exported identities, not just a range. Late arrivals and
	// unresolved rows must never be removed by a successful export.
	rows, err := tx.QueryContext(ctx, `WITH first AS (
 SELECT tenant_id,received_at FROM telemetry_records
 WHERE tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 AND received_at<statement_timestamp()-make_interval(days=>$1)
 ORDER BY received_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
 ), locked AS (
 SELECT r.id,r.received_at,r.payload_bytes FROM telemetry_records r JOIN first f USING(tenant_id)
 WHERE r.tdengine_written AND r.tdengine_rejection IS NULL AND r.compensation_until IS NULL
 AND r.received_at>=f.received_at AND r.received_at<date_trunc('day',f.received_at,'UTC')+interval '24 hours'
 AND r.received_at<statement_timestamp()-make_interval(days=>$1)
 ORDER BY r.received_at,r.id LIMIT 10000 FOR UPDATE OF r SKIP LOCKED
 ), budget AS (
 SELECT id,received_at,sum(payload_bytes) OVER(ORDER BY received_at,id) AS total FROM locked
 ), batch AS (
 SELECT r.* FROM budget JOIN telemetry_records r USING(received_at,id)
 WHERE budget.total<=33554432 OR budget.total=r.payload_bytes
 )
 SELECT id,tenant_id,received_at,ts,json_build_object('tenantId',tenant_id,'deviceId',device_id,'msgId',msg_id,
 'ts',ts,'type',type,'version',version,'modelVersion',model_version,'measurements',measurements,
 'receivedAt',to_char(received_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
 'activationVersion',activation_version,'backfill',backfill,'payload',payload)::text
 FROM batch ORDER BY received_at,id`, days)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	f, err := os.CreateTemp("", "iot-archive-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	digest := sha256.New()
	gzipOut := gzip.NewWriter(io.MultiWriter(f, digest))
	var tenant string
	var ids []int64
	var start, end time.Time
	var lo, hi, total int64
	for rows.Next() {
		var line []byte
		var id, ts int64
		if err = rows.Scan(&id, &tenant, &end, &ts, &line); err != nil {
			return 0, err
		}
		if len(ids) == 0 {
			start = end
			lo, hi = ts, ts
		}
		lo, hi = min(lo, ts), max(hi, ts)
		ids = append(ids, id)
		if _, err = gzipOut.Write(append(line, '\n')); err != nil {
			return 0, err
		}
		total += int64(len(line))
		if total >= 32<<20 {
			break
		}
	}
	if err = rows.Close(); err != nil {
		return 0, err
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	if err = gzipOut.Close(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	size, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	sum := fmt.Sprintf("%x", digest.Sum(nil))
	key := fmt.Sprintf("%s/%s/%s.jsonl.gz", tenant, start.UTC().Format("2006/01/02"), sum)
	if err = sink.Archive(ctx, key, f, sum, size); err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO telemetry_archives(tenant_id,object_key,sha256,samples,bytes,first_at,last_at,first_event,last_event)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, tenant, key, sum, len(ids), size, start, end, lo, hi)
	if err != nil {
		return 0, err
	}
	var removed, marked int
	err = tx.QueryRowContext(ctx, `WITH gone AS (
 DELETE FROM telemetry_records WHERE tenant_id=$1 AND id=ANY($2::bigint[]) AND received_at BETWEEN $3 AND $4
 AND tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 RETURNING tenant_id,device_id,msg_id
 ), marked AS (
 UPDATE telemetry_receipts a SET archived_at=statement_timestamp() FROM gone g
 WHERE (a.tenant_id,a.device_id,a.msg_id)=(g.tenant_id,g.device_id,g.msg_id) RETURNING 1)
 SELECT (SELECT count(*) FROM gone),count(*) FROM marked`, tenant, ids, start, end).Scan(&removed, &marked)
	if err != nil {
		return 0, err
	}
	if removed != len(ids) || removed != marked {
		return 0, errors.New("receipt count mismatch")
	}
	return removed, tx.Commit()
}

// Expiry applies only to verified archives, never unresolved deliveries.
func Maintain(ctx context.Context, db *sql.DB, days, batches int) error {
	if days < 7 || batches < 1 {
		return errors.New("receipt retention must be at least 7 days")
	}
	if _, err := db.ExecContext(ctx, "SELECT prepare_telemetry_months()"); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM telemetry_minutes WHERE minute_at<statement_timestamp()-make_interval(days=>$1)`, days); err != nil {
		return err
	}
	for i := 0; i < batches; i++ {
		result, err := db.ExecContext(ctx, `DELETE FROM telemetry_receipts WHERE ctid IN (SELECT ctid FROM telemetry_receipts WHERE archived_at IS NOT NULL AND received_at<statement_timestamp()-make_interval(days=>$1) ORDER BY received_at LIMIT 10000 FOR UPDATE SKIP LOCKED)`, days)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil || n < 10000 {
			return err
		}
	}
	return nil
}
