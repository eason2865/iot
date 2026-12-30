package postgres

import (
	"context"
	"database/sql"

	"iot/internal/command"
)

func RevokeDevice(ctx context.Context, tx *sql.Tx, tenant, device string) error {
	return revoke(ctx, tx, tenant, "device_id=$2", device, "device_access_disabled")
}

func RevokeIDs(ctx context.Context, tx *sql.Tx, tenant string, ids []string, reason string) error {
	if len(ids) == 0 {
		return nil
	}
	return revoke(ctx, tx, tenant, "id=ANY($2::text[])", ids, reason)
}

// Decide under the command row lock. An admitted delivery can still receive
// an ACK, but may never be retried. Preserve its original ACK grace period.
func revoke(ctx context.Context, tx *sql.Tx, tenant, selector string, target any, reason string) error {
	rule := command.FailDispatch.Rule()
	_, err := tx.ExecContext(ctx, `WITH locked AS MATERIALIZED (
        SELECT id,delivery_attempt,expires_at FROM commands
        WHERE tenant_id=$1 AND `+selector+` AND `+sourceSQL(rule)+`
          AND NOT delivery_revoked AND (delivery_attempt>0 OR expires_at>statement_timestamp())
        ORDER BY id FOR UPDATE
        ), `+observeLockedSQL+`, changed AS (
        UPDATE commands c SET delivery_revoked=true,`+clearDispatchSQL+`,
          delivery_lease_until=CASE WHEN o.delivery_attempt>0 THEN c.delivery_lease_until END,
          status=CASE WHEN o.delivery_attempt=0 THEN $3 ELSE c.status END,
          updated_at=o.observed_at
        FROM observed o WHERE c.id=o.id AND (o.delivery_attempt>0 OR o.expires_at>o.observed_at)
        RETURNING c.id,c.delivery_attempt,c.updated_at)
        INSERT INTO command_events(command_id,event_type,detail,created_at)
        SELECT id,$4,jsonb_build_object('reason',$5::text),updated_at FROM changed WHERE delivery_attempt=0`,
		tenant, target, rule.To, rule.Event, reason)
	return err
}
