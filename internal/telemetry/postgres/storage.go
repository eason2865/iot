package postgres

import (
	"context"
	"database/sql"
)

// Finish releases the lease and publishes the result atomically. A contender,
// expired owner or second completion cannot overwrite the current status.
func (l *ArchiveRun) Finish(ctx context.Context, failed bool) error {
	return l.update(ctx, `UPDATE telemetry_archive_status SET lease_until=NULL,failed=$2,finished_at=statement_timestamp(),
 last_success_at=CASE WHEN $2 THEN last_success_at ELSE statement_timestamp() END
 WHERE generation=$1 AND lease_until>clock_timestamp()`, l.generation, failed)
}

// Refresh the rolling flow estimate once per archive job, not per scrape.
// Align both windows to completed minutes; unresolved receipts also age in.
func (l *ArchiveRun) RefreshArchiveFlow(ctx context.Context, rawDays int) error {
	return l.update(ctx, `WITH bounds AS (
 SELECT date_trunc('minute',statement_timestamp(),'UTC') AS until_at, make_interval(hours=>24*$1) AS retention
 ), flow AS (
 SELECT coalesce((SELECT sum(samples) FROM telemetry_minutes
   WHERE minute_at>=until_at-retention-interval '24 hours' AND minute_at<until_at-retention),0)
 -coalesce((SELECT sum(samples) FROM telemetry_archives
   WHERE verified_at>=until_at-interval '24 hours' AND verified_at<until_at),0) AS net FROM bounds
 )
 UPDATE telemetry_archive_status SET net_due_day=flow.net FROM flow WHERE generation=$2 AND lease_until>clock_timestamp()`, rawDays, l.generation)
}

type StorageSnapshot struct {
	SampleTime, BatchSamples, BatchBytes, FailedTenants, CoverageBytes float64
	LastFinished, LastSuccess                                          float64
	ArchiveObjects, ArchiveSamples, BatchSeconds, NetDueDay            float64
	RawBytes, ReceiptBytes, RejectionBytes, ArchiveBytes, VerifiedAt   float64
	OverflowRows, OverdueSeconds, ArchiveFailed                        float64
}

// Storage reads the oldest eligible row via telemetry_ready_archive. Don't
// count an unbounded backlog on each Core replica. Zero days means paused.
func Storage(ctx context.Context, db *sql.DB, rawDays int) (StorageSnapshot, error) {
	var s StorageSnapshot
	err := db.QueryRowContext(ctx, `SELECT
 (SELECT coalesce(sum(pg_total_relation_size(relid)),0) FROM pg_partition_tree('telemetry_records') WHERE isleaf),
 pg_total_relation_size('telemetry_receipts'),pg_total_relation_size('telemetry_rejections'),coalesce(s.bytes,0),coalesce(extract(epoch FROM s.verified_at),0),
 coalesce(extract(epoch FROM s.finished_at),0),coalesce(extract(epoch FROM s.last_success_at),0),
 coalesce(s.objects,0),coalesce(s.samples,0),coalesce(s.last_batch_seconds,0),coalesce(s.net_due_day,0),
 (SELECT count(*) FROM (SELECT 1 FROM telemetry_records_overflow LIMIT 10001) overflow_rows),
 CASE WHEN $1::integer > 0 THEN greatest(0,extract(epoch FROM statement_timestamp()-make_interval(hours=>24*$1)-
    (SELECT received_at FROM telemetry_records
     WHERE tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
     ORDER BY received_at,id LIMIT 1))) ELSE 0 END,
 CASE WHEN $1 > 0 AND s.failed THEN 1 ELSE 0 END,
 extract(epoch from statement_timestamp()),coalesce(s.last_batch_samples,0),coalesce(s.last_batch_bytes,0),
 (SELECT count(*) FROM telemetry_archive_failures),pg_total_relation_size('telemetry_archive_coverage')
 FROM (VALUES(true)) AS seed(singleton) LEFT JOIN telemetry_archive_status s USING(singleton)`, rawDays).Scan(&s.RawBytes, &s.ReceiptBytes, &s.RejectionBytes, &s.ArchiveBytes, &s.VerifiedAt,
		&s.LastFinished, &s.LastSuccess, &s.ArchiveObjects, &s.ArchiveSamples, &s.BatchSeconds, &s.NetDueDay,
		&s.OverflowRows, &s.OverdueSeconds, &s.ArchiveFailed, &s.SampleTime, &s.BatchSamples, &s.BatchBytes, &s.FailedTenants, &s.CoverageBytes)
	return s, err
}
