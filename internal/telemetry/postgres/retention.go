package postgres

import (
	"context"
	"database/sql"
	"errors"
)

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
            SELECT ctid FROM telemetry_minutes WHERE minute_at<statement_timestamp()-make_interval(hours=>24*$1)
            ORDER BY minute_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
		{receiptDays, `DELETE FROM telemetry_receipts WHERE ctid IN (
            SELECT ctid FROM telemetry_receipts WHERE archived_at IS NOT NULL AND received_at<statement_timestamp()-make_interval(hours=>24*$1)
            ORDER BY received_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
		{receiptDays, `DELETE FROM telemetry_rejections WHERE ctid IN (
            SELECT ctid FROM telemetry_rejections WHERE received_at<statement_timestamp()-make_interval(hours=>24*$1)
            ORDER BY received_at LIMIT $2 FOR UPDATE SKIP LOCKED)`},
		{rawDays, `UPDATE telemetry_rejections SET payload=NULL WHERE ctid IN (
            SELECT ctid FROM telemetry_rejections WHERE payload IS NOT NULL AND received_at<statement_timestamp()-make_interval(hours=>24*$1)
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
