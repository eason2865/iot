package notification

import (
	"context"
	"database/sql"
	"time"
)

// These predicates also drive the partial indexes in migrations/002_fleet.sql.
// Keep the last in-flight attempt pending until its lease ends.
const attemptLimitSQL = "8"
const exhaustedSQL = `sent_at IS NULL AND attempts=` + attemptLimitSQL + ` AND available_at<=now()`
const BacklogSQL = `SELECT o.created_at, (` + exhaustedSQL + `) AS exhausted
 FROM fleet_webhook_outbox o JOIN fleet_webhook_destinations d USING(tenant_id)
 WHERE o.sent_at IS NULL`

func Cleanup(ctx context.Context, db *sql.DB, tenants []string) error {
	// No destination is configured for most tenants. Expire their untouched events,
	// but preserve any failed delivery or manual retry until acknowledged.
	_, err := db.ExecContext(ctx, `DELETE FROM fleet_webhook_outbox WHERE id IN (
		SELECT id FROM fleet_webhook_outbox
		WHERE (coalesce(cardinality($1::text[]),0)=0 OR tenant_id=ANY($1)) AND (
		  sent_at < now()-interval '7 days' OR (
		    attempts=0 AND requeued_at IS NULL AND sent_at IS NULL AND created_at < now()-interval '7 days'
		    AND NOT EXISTS(SELECT 1 FROM fleet_webhook_destinations d WHERE d.tenant_id=fleet_webhook_outbox.tenant_id)))
		ORDER BY id LIMIT 1000 FOR UPDATE SKIP LOCKED)`, tenants)
	return err
}

type FailedWebhookDelivery struct {
	ID, AlarmID int64
	Event       string
	CreatedAt   time.Time
}

func FailedDeliveries(ctx context.Context, db *sql.DB, tenant string, before int64) ([]FailedWebhookDelivery, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,alarm_id,event,created_at FROM fleet_webhook_outbox
		WHERE tenant_id=$1 AND ($2::bigint=0 OR id<$2) AND `+exhaustedSQL+`
		ORDER BY id DESC LIMIT 51`, tenant, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []FailedWebhookDelivery
	for rows.Next() {
		var d FailedWebhookDelivery
		if err := rows.Scan(&d.ID, &d.AlarmID, &d.Event, &d.CreatedAt); err != nil {
			return nil, err
		}
		items = append(items, d)
	}
	return items, rows.Err()
}

func RetryDelivery(ctx context.Context, db *sql.DB, tenant string, id int64) error {
	result, err := db.ExecContext(ctx, `UPDATE fleet_webhook_outbox SET attempts=0,available_at=now(),requeued_at=now()
		WHERE tenant_id=$1 AND id=$2 AND `+exhaustedSQL, tenant, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return sql.ErrNoRows
	}
	return err
}
