package postgres

import (
	"context"
	"database/sql"

	"iot/internal/command"
)

// ResumeNotices makes a new Kafka publication due without resetting its
// sequence number. Return only terminal or exhausted undelivered IDs that
// must be replaced. A delayed worker must never be able to admit those IDs.
func ResumeNotices(ctx context.Context, tx *sql.Tx, tenant string, ids []string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `WITH locked AS MATERIALIZED (
		SELECT id,status,expires_at,dispatch_attempts FROM commands
		WHERE tenant_id=$1 AND id=ANY($2::text[]) AND delivery_attempt=0 AND NOT delivery_revoked
		ORDER BY id FOR UPDATE
	), `+observeLockedSQL+`, reusable AS (
		UPDATE commands c SET status='created', next_dispatch_at=l.observed_at, updated_at=l.observed_at
		FROM observed l WHERE c.id=l.id AND l.status IN ('created','published')
		  AND l.expires_at>l.observed_at AND l.dispatch_attempts<$3
		RETURNING c.id,c.updated_at
	), audit AS (
		INSERT INTO command_events(command_id,event_type,detail,created_at)
		SELECT id,'requeued','{"reason":"notification_resumed"}'::jsonb,updated_at FROM reusable
	)
	SELECT id FROM locked EXCEPT SELECT id FROM reusable`, tenant, ids, command.MaxDispatchAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var replace []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		replace = append(replace, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return replace, RevokeIDs(ctx, tx, tenant, replace, "notification_replaced")
}
