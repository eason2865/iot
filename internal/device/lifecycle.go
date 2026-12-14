// Package device handles credential and lifecycle changes under the device lock.
package device

import (
	"context"
	"database/sql"

	"iot/internal/contracts"
)

type Update struct {
	SiteID    *string `json:"siteId,omitempty"`
	Lifecycle string  `json:"lifecycle,omitempty"`
	Secret    string  `json:"secret,omitempty"`
	Revoke    bool    `json:"revoke,omitempty"`
}

type Change struct {
	update Update
	hash   *string
}

// Prepare validates the change and hashes any replacement before opening a transaction.
func (update Update) Prepare() (Change, error) {
	if update.SiteID != nil && *update.SiteID != "" && !contracts.IsValidTopicPart(*update.SiteID) ||
		update.Lifecycle != "" && update.Lifecycle != "active" && update.Lifecycle != "disabled" && update.Lifecycle != "retired" ||
		update.Revoke && update.Secret != "" {
		return Change{}, contracts.ErrInvalidPayload
	}
	var nextHash *string
	if update.Secret != "" {
		hash, err := HashSecret(update.Secret)
		if err != nil {
			return Change{}, contracts.ErrInvalidPayload
		}
		nextHash = &hash
	}
	if update.Revoke || update.Lifecycle == "retired" {
		empty := ""
		nextHash = &empty
	}
	return Change{update: update, hash: nextHash}, nil
}

func (c Change) Withdrawn() bool {
	return c.update.Revoke || c.update.Lifecycle == "disabled" || c.update.Lifecycle == "retired"
}

// Apply shares its transaction with OTA withdrawal, alarm closure and command revocation.
func (c Change) Apply(ctx context.Context, tx *sql.Tx, tenant, id string) error {
	update, nextHash := c.update, c.hash
	const reactivating = `(lifecycle<>'active' OR secret_hash='')
			AND COALESCE(NULLIF($4,''),lifecycle)='active' AND COALESCE($5,secret_hash)<>''`
	res, err := tx.ExecContext(ctx, `UPDATE devices SET site_id=COALESCE($3,site_id),lifecycle=COALESCE(NULLIF($4,''),lifecycle),
		site_bound_at=CASE WHEN site_id IS DISTINCT FROM COALESCE($3,site_id) THEN clock_timestamp() ELSE site_bound_at END,
		activation_version=activation_version+CASE WHEN `+reactivating+` THEN 1 ELSE 0 END,
		reactivated_at=CASE WHEN `+reactivating+`
			THEN clock_timestamp() ELSE reactivated_at END,
		secret_hash=COALESCE($5,secret_hash),updated_at=now()
		WHERE tenant_id=$1 AND device_id=$2 AND lifecycle<>'retired'`, tenant, id, update.SiteID, update.Lifecycle, nextHash)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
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
