package postgres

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

// The CronJob has a single writer. Fence manual runs and restarts with a
// database-clock lease rather than updating every source row twice. The
// three-minute batch deadline leaves a minute for recovery and cleanup.
func ArchiveBatch(ctx context.Context, db *sql.DB, sink ArchiveSink, days int) (int, error) {
	if days < 7 {
		return 0, errors.New("raw retention must be at least 7 days")
	}
	var generation int64
	err := db.QueryRowContext(ctx, `INSERT INTO telemetry_archive_status AS s(singleton,failed,generation,lease_until)
 VALUES(true,false,1,clock_timestamp()+interval '4 minutes')
 ON CONFLICT(singleton) DO UPDATE SET generation=s.generation+1, lease_until=clock_timestamp()+interval '4 minutes'
 WHERE s.lease_until IS NULL OR s.lease_until<=clock_timestamp() RETURNING generation`).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errors.New("archive batch already leased")
	}
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			// Even if cleanup fails a crashed writer's lease expires automatically.
			_, _ = db.ExecContext(cleanup, `UPDATE telemetry_archive_status SET lease_until=NULL WHERE generation=$1`, generation)
		}
	}()
	started := time.Now()
	batch, err := readArchiveBatch(ctx, db, days)
	if err != nil || len(batch.ids) == 0 {
		return 0, err
	}
	if err = batch.upload(ctx, sink); err != nil {
		return 0, err
	}
	if err = batch.finalize(ctx, db, generation, started); err != nil {
		return 0, err
	}
	committed = true
	return len(batch.ids), nil
}

type archiveBatch struct {
	tenant, key, sum string
	size             int64
	ids              []int64
	times            []time.Time
	versions         []string
	lines            [][]byte
}

// One statement snapshot. Buffer only a bounded page and return the pool
// connection before compression, object transfer and read-back verification.
func readArchiveBatch(ctx context.Context, db *sql.DB, days int) (archiveBatch, error) {
	var b archiveBatch
	rows, err := db.QueryContext(ctx, `WITH first AS (
 SELECT tenant_id,received_at FROM telemetry_records
 WHERE tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 AND received_at<statement_timestamp()-make_interval(days=>$1)
 ORDER BY received_at,id LIMIT 1
 ), candidates AS (
 SELECT r.id,r.received_at,r.payload_bytes FROM telemetry_records r JOIN first f USING(tenant_id)
 WHERE r.tdengine_written AND r.tdengine_rejection IS NULL AND r.compensation_until IS NULL
 AND r.received_at>=f.received_at AND r.received_at<date_trunc('day',f.received_at,'UTC')+interval '24 hours'
 AND r.received_at<statement_timestamp()-make_interval(days=>$1)
 ORDER BY r.received_at,r.id LIMIT 10000
 ), budget AS (
 SELECT id,received_at,sum(payload_bytes) OVER(ORDER BY received_at,id) AS total FROM candidates
 ), batch AS (
 SELECT r.*,r.xmin::text AS row_version FROM budget JOIN telemetry_records r USING(received_at,id)
 WHERE budget.total<=33554432 OR budget.total=r.payload_bytes
 )
 SELECT id,tenant_id,received_at,row_version,`+archiveJSON+`
 FROM batch ORDER BY received_at,id`, days)
	if err != nil {
		return b, err
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var id int64
		var stamp time.Time
		var version string
		var line []byte
		if err = rows.Scan(&id, &b.tenant, &stamp, &version, &line); err != nil {
			return b, err
		}
		total += len(line) + 1
		if total > 32<<20 && len(b.ids) > 0 {
			break
		}
		b.ids = append(b.ids, id)
		b.times = append(b.times, stamp)
		b.versions = append(b.versions, version)
		b.lines = append(b.lines, line)
	}
	if err = rows.Close(); err != nil {
		return b, err
	}
	return b, rows.Err()
}

func (b *archiveBatch) upload(ctx context.Context, sink ArchiveSink) error {
	f, err := os.CreateTemp("", "iot-archive-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	digest := sha256.New()
	out := gzip.NewWriter(io.MultiWriter(f, digest))
	for _, line := range b.lines {
		if _, err = out.Write(line); err != nil {
			return err
		}
		if _, err = out.Write([]byte{'\n'}); err != nil {
			return err
		}
	}
	b.lines = nil
	if err = out.Close(); err != nil {
		return err
	}
	if b.size, err = f.Seek(0, io.SeekCurrent); err != nil {
		return err
	}
	b.sum = fmt.Sprintf("%x", digest.Sum(nil))
	b.key = fmt.Sprintf("%s/%s/%s.jsonl.gz", b.tenant, b.times[0].UTC().Format("2006/01/02"), b.sum)
	return sink.Archive(ctx, b.key, f, b.sum, b.size)
}

func (b *archiveBatch) finalize(ctx context.Context, db *sql.DB, generation int64, started time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var valid bool
	if err = tx.QueryRowContext(ctx, `SELECT true FROM telemetry_archive_status WHERE generation=$1 AND lease_until>clock_timestamp() FOR UPDATE`, generation).Scan(&valid); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New("archive lease lost")
		}
		return err
	}
	start, end := b.times[0], b.times[len(b.times)-1]
	// Match the exact primary key and snapshot row version. Any update during
	// upload invalidates the entire batch, including its coverage and receipts.
	var removed, marked int
	err = tx.QueryRowContext(ctx, `WITH gone AS (
 DELETE FROM telemetry_records r USING unnest($2::bigint[], $5::timestamptz[], $6::text[]) AS v(row_id,stamp,version_id)
 WHERE r.tenant_id=$1 AND r.received_at BETWEEN $3 AND $4
 AND r.id=v.row_id AND r.received_at=v.stamp AND r.xmin::text=v.version_id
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
 SELECT (SELECT count(*) FROM gone),count(*) FROM marked`, b.tenant, b.ids, start, end, b.times, b.versions).Scan(&removed, &marked)
	if err != nil {
		return err
	}
	if removed != len(b.ids) || removed != marked {
		return errors.New("archive snapshot or receipt count mismatch")
	}
	_, err = tx.ExecContext(ctx, `WITH added AS (
 INSERT INTO telemetry_archives(tenant_id,object_key,sha256,samples,bytes,first_at,last_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING verified_at,samples,bytes)
 UPDATE telemetry_archive_status s SET lease_until=NULL,objects=s.objects+1,
 samples=s.samples+a.samples,bytes=s.bytes+a.bytes,verified_at=a.verified_at,last_batch_seconds=$8 FROM added a`,
		b.tenant, b.key, b.sum, removed, b.size, start, end, time.Since(started).Seconds())
	if err != nil {
		return err
	}
	return tx.Commit()
}

// ExpireHistory keeps terminal rejection identities and reasons for the full
// deduplication window. Only verified acceptances are eligible for deletion.
// Each queue gets a separate bounded budget so a backlog cannot starve another.
func ExpireHistory(ctx context.Context, db *sql.DB, rawDays, receiptDays, batches int) error {
	if rawDays < 7 || receiptDays <= rawDays || batches < 1 {
		return errors.New("invalid telemetry retention window or batch count")
	}
	const limit = 10000
	for _, task := range []struct {
		days  int
		query string
	}{
		{receiptDays, `DELETE FROM telemetry_minutes WHERE ctid IN (
            SELECT ctid FROM telemetry_minutes WHERE minute_at<statement_timestamp()-make_interval(days=>$1)
            ORDER BY minute_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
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
