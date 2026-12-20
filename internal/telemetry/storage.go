package telemetry

import (
	"context"
	"database/sql"
)

// One row per installation, independent of the archive transaction that may
// have rolled back. A successful empty run also clears a previous failure.
func RecordArchiveResult(ctx context.Context, db *sql.DB, failed bool) error {
	_, err := db.ExecContext(ctx, `INSERT INTO telemetry_archive_status(singleton,failed) VALUES (true,$1)
 ON CONFLICT (singleton) DO UPDATE SET failed=excluded.failed,finished_at=statement_timestamp()`, failed)
	return err
}

type StorageSnapshot struct {
	RawBytes, ReceiptBytes, RejectionBytes, ArchiveBytes, VerifiedAt float64
	OverflowRows, OverdueSeconds, ArchiveFailed                      float64
}

// Storage reads the oldest eligible row via telemetry_ready_archive. Don't
// count an unbounded backlog on each Core replica. Zero days means paused.
func Storage(ctx context.Context, db *sql.DB, rawDays int) (StorageSnapshot, error) {
	var s StorageSnapshot
	err := db.QueryRowContext(ctx, `SELECT
 (SELECT coalesce(sum(pg_total_relation_size(relid)),0) FROM pg_partition_tree('telemetry_records') WHERE isleaf),
 pg_total_relation_size('telemetry_receipts'),pg_total_relation_size('telemetry_rejections'),coalesce(sum(bytes),0),coalesce(extract(epoch FROM max(verified_at)),0),
 (SELECT count(*) FROM (SELECT 1 FROM telemetry_records_overflow LIMIT 10001) overflow_rows),
 CASE WHEN $1::integer > 0 THEN greatest(0,extract(epoch FROM statement_timestamp()-make_interval(days=>$1)-
    (SELECT received_at FROM telemetry_records
     WHERE tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
     ORDER BY received_at,id LIMIT 1))) ELSE 0 END,
 CASE WHEN $1 > 0 AND (SELECT failed FROM telemetry_archive_status) THEN 1 ELSE 0 END
 FROM telemetry_archives`, rawDays).Scan(&s.RawBytes, &s.ReceiptBytes, &s.RejectionBytes, &s.ArchiveBytes, &s.VerifiedAt,
		&s.OverflowRows, &s.OverdueSeconds, &s.ArchiveFailed)
	return s, err
}
