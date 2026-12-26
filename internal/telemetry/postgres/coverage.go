package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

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
