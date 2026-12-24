package postgres

import (
	"context"
	"database/sql"

	"iot/internal/device"
)

// Apply shares its transaction with OTA withdrawal, alarm closure and command revocation.
func Apply(ctx context.Context, tx *sql.Tx, tenant, id string, c device.Change) error {
	nextHash := c.SecretHash
	const reactivating = `(lifecycle<>'active' OR secret_hash='')
			AND COALESCE(NULLIF($4,''),lifecycle)='active' AND COALESCE($5,secret_hash)<>''`
	res, err := tx.ExecContext(ctx, `UPDATE devices SET registry_revision=registry_revision+1,site_id=COALESCE($3,site_id),lifecycle=COALESCE(NULLIF($4,''),lifecycle),
		site_bound_at=CASE WHEN site_id IS DISTINCT FROM COALESCE($3,site_id) THEN clock_timestamp() ELSE site_bound_at END,
		activation_version=activation_version+CASE WHEN `+reactivating+` THEN 1 ELSE 0 END,
		reactivated_at=CASE WHEN `+reactivating+`
			THEN clock_timestamp() ELSE reactivated_at END,
		secret_hash=COALESCE($5,secret_hash),updated_at=now()
		WHERE tenant_id=$1 AND device_id=$2 AND lifecycle<>'retired' AND registry_revision=$6`, tenant, id, c.SiteID, c.Lifecycle(), nextHash, c.Revision)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var revision int64
		if err := tx.QueryRowContext(ctx, "SELECT registry_revision FROM devices WHERE tenant_id=$1 AND device_id=$2", tenant, id).Scan(&revision); err != nil {
			return err
		}
		if revision != c.Revision {
			return device.ErrRevisionConflict
		}
		return sql.ErrNoRows
	}
	withdrawn := c.Withdrawn()
	if nextHash != nil || withdrawn {
		_, err = tx.ExecContext(ctx, `UPDATE device_state SET connected=false,
			last_seen_at=CASE WHEN $3 THEN NULL ELSE last_seen_at END,updated_at=now()
			WHERE tenant_id=$1 AND device_id=$2`, tenant, id, withdrawn)
		if err != nil {
			return err
		}
	}
	return nil
}
