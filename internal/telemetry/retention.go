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
 SELECT id,tenant_id,received_at,json_build_object('tenantId',tenant_id,'deviceId',device_id,'msgId',msg_id,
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
	var total int64
	for rows.Next() {
		var line []byte
		var id int64
		if err = rows.Scan(&id, &tenant, &end, &line); err != nil {
			return 0, err
		}
		if len(ids) == 0 {
			start = end
		}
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
	_, err = tx.ExecContext(ctx, `INSERT INTO telemetry_archives(tenant_id,object_key,sha256,samples,bytes,first_at,last_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7)`, tenant, key, sum, len(ids), size, start, end)
	if err != nil {
		return 0, err
	}
	var removed, marked int
	err = tx.QueryRowContext(ctx, `WITH gone AS (
 DELETE FROM telemetry_records WHERE tenant_id=$1 AND id=ANY($2::bigint[]) AND received_at BETWEEN $3 AND $4
 AND tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 RETURNING tenant_id,device_id,msg_id,ts,received_at,backfill
 ), stamps AS (
 SELECT tenant_id,device_id,'event' AS clock,to_timestamp(ts / 1000) + (ts % 1000) * interval '1 millisecond' AS stamp FROM gone
 UNION ALL
 SELECT tenant_id,device_id,'received',received_at FROM gone WHERE NOT backfill
 ), coverage AS (
 INSERT INTO telemetry_archive_coverage AS c(tenant_id,device_id,clock,utc_day,first_at,last_at)
 SELECT tenant_id,device_id,clock,(stamp AT TIME ZONE 'UTC')::date,min(stamp),max(stamp)
 FROM stamps GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
 ON CONFLICT (tenant_id,device_id,clock,utc_day) DO UPDATE
 SET first_at=least(c.first_at,excluded.first_at),last_at=greatest(c.last_at,excluded.last_at)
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

// ExpireHistory keeps terminal rejection identities and reasons for the full
// deduplication window. Only verified acceptances are eligible for deletion.
// Each queue gets a separate bounded budget so a backlog cannot starve another.
func ExpireHistory(ctx context.Context, db *sql.DB, rawDays, receiptDays, batches int) error {
	if rawDays < 7 || receiptDays <= rawDays || batches < 1 {
		return errors.New("invalid telemetry retention window or batch count")
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM telemetry_minutes WHERE minute_at<statement_timestamp()-make_interval(days=>$1)`, receiptDays); err != nil {
		return err
	}
	const limit = 10000
	for _, task := range []struct {
		days  int
		query string
	}{
		{receiptDays, `DELETE FROM telemetry_receipts WHERE ctid IN (
            SELECT ctid FROM telemetry_receipts WHERE archived_at IS NOT NULL AND received_at<statement_timestamp()-make_interval(days=>$1)
            ORDER BY received_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
		{receiptDays, `DELETE FROM telemetry_rejections WHERE ctid IN (
            SELECT ctid FROM telemetry_rejections WHERE received_at<statement_timestamp()-make_interval(days=>$1)
            ORDER BY received_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
		{rawDays, `UPDATE telemetry_rejections SET payload=NULL WHERE ctid IN (
            SELECT ctid FROM telemetry_rejections WHERE payload IS NOT NULL AND received_at<statement_timestamp()-make_interval(days=>$1)
            ORDER BY received_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
	} {
		for range batches {
			result, err := db.ExecContext(ctx, task.query, task.days, limit)
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if n < limit {
				break
			}
		}
	}
	return nil
}

// CheckRawCoverage runs after reading the fallback rows. An eviction visible
// to that read has already committed its coverage in the same transaction.
// Within one device and UTC day, conservatively reject overlapping ranges.
func CheckRawCoverage(ctx context.Context, db *sql.DB, tenant, device string, from, to time.Time, received bool) error {
	clock := "event"
	if received {
		clock = "received"
	} else {
		from, to = time.UnixMilli(from.UnixMilli()), time.UnixMilli(to.UnixMilli())
	}
	if !from.Before(to) {
		return nil
	}
	var archived bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_archive_coverage
 WHERE tenant_id=$1 AND device_id=$2 AND clock=$3
 AND utc_day BETWEEN ($4::timestamptz AT TIME ZONE 'UTC')::date AND ($5::timestamptz AT TIME ZONE 'UTC')::date
 AND first_at<$5 AND last_at>=$4)`, tenant, device, clock, from, to).Scan(&archived)
	if err != nil {
		return err
	}
	if archived {
		return errors.New("historical series requires archived samples")
	}
	return nil
}
