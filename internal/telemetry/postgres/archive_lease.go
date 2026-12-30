package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"iot/internal/telemetry/application"
	"iot/internal/telemetry/archive"
)

// The CronJob has a single writer. Fence manual runs and restarts with a
// database-clock lease rather than updating every source row twice. The
// three-minute batch deadline leaves a minute for recovery and cleanup.
func ArchiveBatch(ctx context.Context, db *sql.DB, sink archive.Sink, days int) (int, error) {
	run, err := BeginArchive(ctx, db)
	if err != nil {
		return 0, err
	}
	defer run.Release(ctx)
	batch, err := run.Batches(sink, days, application.Limits{Batches: 1})(ctx)
	return batch.Samples, err
}

var ErrArchiveBusy = errors.New("archive already leased")
var ErrLeaseLost = errors.New("archive lease lost")

// One generation owns all batches and the final result, even for empty jobs.
func BeginArchive(ctx context.Context, db *sql.DB) (*ArchiveRun, error) {
	var generation int64
	err := db.QueryRowContext(ctx, `INSERT INTO telemetry_archive_status AS s(singleton,failed,generation,lease_until)
 VALUES(true,false,1,clock_timestamp()+interval '4 minutes')
 ON CONFLICT(singleton) DO UPDATE SET generation=s.generation+1, lease_until=clock_timestamp()+interval '4 minutes'
 WHERE s.lease_until IS NULL OR s.lease_until<=clock_timestamp() RETURNING generation`).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrArchiveBusy
	}
	if err != nil {
		return nil, err
	}
	return &ArchiveRun{db, generation}, nil
}

type ArchiveRun struct {
	db         *sql.DB
	generation int64
}

func (l *ArchiveRun) Release(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _ = l.db.ExecContext(ctx, `UPDATE telemetry_archive_status SET lease_until=NULL WHERE generation=$1 AND lease_until IS NOT NULL`, l.generation)
}

func (l *ArchiveRun) DeferTenant(ctx context.Context, tenant string, err error) error {
	return deferTenant(ctx, l.db, tenant, l.generation, err)
}

type archiveBatch struct {
	tenant   string
	next     *archiveCursor
	ids      []int64
	times    []time.Time
	versions []string
	lines    [][]byte
	rawBytes int
}

// Only SQLSTATE class 22 identifies malformed data. Connectivity, schema,
// permission and cancellation failures are not tenant-specific.
func tenantDataError(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && len(pg.Code) == 5 && pg.Code[:2] == "22"
}

type archiveCursor struct {
	tenant string
	stamp  time.Time
	id     int64
}

// Recheck the oldest eligible key even when a page was read ahead. A late
// receipt, a newly eligible tenant or a concurrent update can change the head.
func archiveHead(ctx context.Context, db *sql.DB, days int) (archiveCursor, error) {
	var c archiveCursor
	err := db.QueryRowContext(ctx, `SELECT tenant_id,received_at,id FROM telemetry_records r
 WHERE NOT EXISTS (SELECT 1 FROM telemetry_archive_failures f WHERE f.tenant_id=r.tenant_id AND f.retry_at>statement_timestamp())
 AND tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 AND received_at<statement_timestamp()-make_interval(hours=>24*$1)
 ORDER BY received_at,id LIMIT 1`, days).Scan(&c.tenant, &c.stamp, &c.id)
	return c, err
}

func readArchiveBatch(ctx context.Context, db *sql.DB, days int, first archiveCursor) (archiveBatch, error) {
	b := archiveBatch{tenant: first.tenant}
	// Stream the ordered page once. Keeping xmin and the running byte
	// count on the candidate avoids probing the primary key again for
	// every row, including those outside the payload budget.
	rows, err := db.QueryContext(ctx, `WITH batch AS (
 SELECT r.*,r.xmin::text AS row_version,
 sum(payload_bytes) OVER (ORDER BY received_at,id ROWS UNBOUNDED PRECEDING) AS total
 FROM telemetry_records r
 WHERE tenant_id=$2 AND tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 AND received_at>=$3 AND (received_at,id)>=($3,$4) AND received_at<date_trunc('day',$3::timestamptz,'UTC')+interval '24 hours'
 AND received_at<statement_timestamp()-make_interval(hours=>24*$1)
 ORDER BY received_at,id LIMIT 10000
 )
 SELECT id,tenant_id,received_at,row_version,`+archiveJSON+`
 FROM batch WHERE total<=$5 OR total=payload_bytes
 ORDER BY received_at,id`, days, first.tenant, first.stamp, first.id, archive.MaxPageBytes)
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
		if total > archive.MaxPageBytes && len(b.ids) > 0 {
			b.next = &archiveCursor{b.tenant, stamp, id}
			break
		}
		b.ids = append(b.ids, id)
		b.times = append(b.times, stamp)
		b.versions = append(b.versions, version)
		b.rawBytes = total
		b.lines = append(b.lines, line)
	}
	if err = rows.Close(); err != nil {
		return b, err
	}
	return b, rows.Err()
}

func (b *archiveBatch) finalize(ctx context.Context, db *sql.DB, generation int64, started time.Time, object archive.Object) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var valid bool
	if err = tx.QueryRowContext(ctx, `SELECT true FROM telemetry_archive_status WHERE generation=$1 AND lease_until>clock_timestamp() FOR UPDATE`, generation).Scan(&valid); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		return err
	}
	start, end := b.times[0], b.times[len(b.times)-1]
	// Match the exact primary key and snapshot row version. Any update during
	// upload invalidates the entire batch, including its coverage and receipts.
	// Narrow the scan even if many pages share the same timestamp.
	// IDs increase within a timestamp but can decrease between timestamps.
	idBounds := ""
	args := []any{b.tenant, b.ids, start, end, b.times, b.versions}
	if start.Equal(end) {
		idBounds = " AND r.id BETWEEN $7 AND $8"
		args = append(args, b.ids[0], b.ids[len(b.ids)-1])
	}
	var removed, marked int
	err = tx.QueryRowContext(ctx, `WITH gone AS (
 DELETE FROM telemetry_records r USING unnest($2::bigint[], $5::timestamptz[], $6::text[]) AS v(row_id,stamp,version_id)
 WHERE r.tenant_id=$1 AND r.received_at BETWEEN $3 AND $4`+idBounds+`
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
 SELECT (SELECT count(*) FROM gone),count(*) FROM marked`, args...).Scan(&removed, &marked)
	if err != nil {
		return err
	}
	if removed != len(b.ids) || removed != marked {
		return errors.New("archive snapshot or receipt count mismatch")
	}
	// After receipt expiry an exact replay can yield the same verified object.
	// Count only a new catalog entry. A conflict permits eviction only when the
	// entire immutable manifest agrees with the reverified object and source.
	result, err := tx.ExecContext(ctx, `WITH recovered AS (DELETE FROM telemetry_archive_failures WHERE tenant_id=$1), added AS (
 INSERT INTO telemetry_archives(tenant_id,object_key,sha256,samples,bytes,first_at,last_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (tenant_id,object_key) DO NOTHING RETURNING 1)
 UPDATE telemetry_archive_status s SET objects=s.objects+a.n,
 samples=s.samples+a.n*$4,bytes=s.bytes+a.n*$5,verified_at=statement_timestamp(),
 last_batch_seconds=$8,last_batch_samples=$4,last_batch_bytes=$9
 FROM (SELECT count(*) AS n FROM added) a
 WHERE a.n=1 OR EXISTS (SELECT 1 FROM telemetry_archives
 WHERE tenant_id=$1 AND object_key=$2 AND sha256=$3 AND samples=$4 AND bytes=$5 AND first_at=$6 AND last_at=$7 FOR SHARE)`,
		b.tenant, object.Key, object.Sum, removed, object.Size, start, end, time.Since(started).Seconds(), b.rawBytes)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return fmt.Errorf("%w: archive manifest mismatch", archive.ErrTenantData)
	}
	return tx.Commit()
}

// Fence the failure update with the same lease as the success path. A
// stale writer cannot defer a tenant after another run has taken over.
func deferTenant(ctx context.Context, db *sql.DB, tenant string, generation int64, cause error) error {
	var attempts int
	err := db.QueryRowContext(ctx, `WITH owned AS (
 SELECT 1 FROM telemetry_archive_status WHERE generation=$1 AND lease_until>clock_timestamp() FOR UPDATE
 )
 INSERT INTO telemetry_archive_failures AS f(tenant_id,attempts,failed_at,retry_at)
 SELECT $2,1,statement_timestamp(),statement_timestamp()+interval '15 minutes' FROM owned
 ON CONFLICT(tenant_id) DO UPDATE SET attempts=f.attempts+1,failed_at=excluded.failed_at,
 retry_at=excluded.failed_at+interval '15 minutes' * (1 << least(f.attempts,2))
 RETURNING attempts`, generation, tenant).Scan(&attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return cause
	}
	if err != nil {
		return errors.Join(cause, err)
	}
	return &archive.Deferred{Tenant: tenant, Attempts: attempts, Cause: cause}
}

func (l *ArchiveRun) pending(ctx context.Context) (int, error) {
	var count int
	err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM telemetry_archive_failures").Scan(&count)
	return count, err
}

func (l *ArchiveRun) renew(ctx context.Context) error {
	return l.update(ctx, `UPDATE telemetry_archive_status SET lease_until=clock_timestamp()+interval '4 minutes'
 WHERE generation=$1 AND lease_until>clock_timestamp()`, l.generation)
}

func (l *ArchiveRun) update(ctx context.Context, query string, args ...any) error {
	result, err := l.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrLeaseLost
	}
	return err
}

func (l *ArchiveRun) Ship(ctx context.Context, sink archive.Sink, rawDays, receiptDays int, limits application.Limits, logf func(string, ...any)) error {
	return application.Ship(ctx, limits, l.Batches(sink, rawDays, limits), application.Maintenance{
		Pending: l.pending,
		Refresh: func(op context.Context) error { return l.RefreshArchiveFlow(op, rawDays) },
		Expire: func(op context.Context) error {
			if err := l.renew(op); err != nil {
				return err
			}
			op, cancel := context.WithTimeout(op, 3*time.Minute)
			defer cancel()
			return ExpireHistory(op, l.db, rawDays, receiptDays, limits.Batches)
		},
	}, logf)
}
