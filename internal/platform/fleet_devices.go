package platform

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"iot/internal/contracts"
	"iot/internal/ota"
)

type FleetDevice struct {
	DeviceID     string     `json:"deviceId"`
	ProductID    string     `json:"productId"`
	SiteID       string     `json:"siteId"`
	ModelVersion int        `json:"modelVersion"`
	Lifecycle    string     `json:"lifecycle"`
	Revoked      bool       `json:"revoked"`
	LastSeen     *time.Time `json:"lastSeenAt,omitempty"`
}

type FleetRegistration struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	SiteID    string `json:"siteId"`
	Secret    string `json:"secret"`
}

func validFleetID(id string) bool {
	return contracts.IsValidTopicPart(id) && id != "." && id != ".."
}

func (s *PostgresStore) ImportFleetDevices(ctx context.Context, tenant string, devices []FleetRegistration) error {
	if len(devices) == 0 || len(devices) > 20 {
		return contracts.ErrInvalidPayload
	}
	hashes := make([]string, len(devices))
	seen := make(map[string]bool, len(devices))
	for i, device := range devices {
		if !validFleetID(device.DeviceID) || !validFleetID(device.SiteID) || seen[device.DeviceID] {
			return contracts.ErrInvalidPayload
		}
		if contracts.ValidateProductID(device.ProductID) != nil || len(device.Secret) < 16 {
			return contracts.ErrInvalidPayload
		}
		hash, err := HashDeviceSecret(device.Secret)
		if err != nil {
			return contracts.ErrInvalidPayload
		}
		seen[device.DeviceID], hashes[i] = true, hash
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Keep the batch on one catalog revision while a publisher may add versions.
	var tenantID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tenants WHERE id=$1 FOR SHARE`, tenant).Scan(&tenantID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	for i, device := range devices {
		d := Device{TenantID: tenant, DeviceID: device.DeviceID, ProductID: device.ProductID}
		if _, err := insertDevice(ctx, tx, d, device.SiteID, hashes[i]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

const fleetDeviceSelect = `SELECT d.device_id,d.product_id,d.site_id,d.model_version,d.lifecycle,d.secret_hash='',st.last_seen_at
    FROM devices d LEFT JOIN device_state st USING (tenant_id,device_id)`

func (s *PostgresStore) FleetDevice(ctx context.Context, tenant, device string) (FleetDevice, error) {
	d, err := scanFleetDevice(s.db.QueryRowContext(ctx, fleetDeviceSelect+` WHERE d.tenant_id=$1 AND d.device_id=$2`, tenant, device))
	if errors.Is(err, sql.ErrNoRows) {
		return FleetDevice{}, ErrNotFound
	}
	return d, err
}

func scanFleetDevice(row interface{ Scan(...any) error }) (FleetDevice, error) {
	var d FleetDevice
	err := row.Scan(&d.DeviceID, &d.ProductID, &d.SiteID, &d.ModelVersion, &d.Lifecycle, &d.Revoked, &d.LastSeen)
	return d, err
}

func (s *PostgresStore) FleetDevices(ctx context.Context, tenant, site, product, after string) ([]FleetDevice, error) {
	rows, err := s.db.QueryContext(ctx, fleetDeviceSelect+`
 WHERE d.tenant_id=$1 AND ($2='' OR d.site_id=$2) AND ($3='' OR d.product_id=$3) AND d.device_id>$4
		ORDER BY d.device_id LIMIT 101`, tenant, site, product, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []FleetDevice{}
	for rows.Next() {
		d, err := scanFleetDevice(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, d)
	}
	return result, rows.Err()
}

type FleetDeviceUpdate struct {
	SiteID    *string `json:"siteId,omitempty"`
	Lifecycle string  `json:"lifecycle,omitempty"`
	Secret    string  `json:"secret,omitempty"`
	Revoke    bool    `json:"revoke,omitempty"`
}

func (s *PostgresStore) UpdateFleetDevice(ctx context.Context, tenant, device string, update FleetDeviceUpdate) error {
	if update.SiteID != nil && *update.SiteID != "" && !validFleetID(*update.SiteID) ||
		update.Lifecycle != "" && update.Lifecycle != "active" && update.Lifecycle != "disabled" && update.Lifecycle != "retired" ||
		update.Revoke && update.Secret != "" {
		return contracts.ErrInvalidPayload
	}
	var nextHash *string
	if update.Secret != "" {
		hash, err := HashDeviceSecret(update.Secret)
		if err != nil || len(update.Secret) < 16 {
			return contracts.ErrInvalidPayload
		}
		nextHash = &hash
	}
	if update.Revoke || update.Lifecycle == "retired" {
		empty := ""
		nextHash = &empty
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE devices SET site_id=COALESCE($3,site_id),lifecycle=COALESCE(NULLIF($4,''),lifecycle),
		secret_hash=COALESCE($5,secret_hash),updated_at=now()
		WHERE tenant_id=$1 AND device_id=$2 AND lifecycle<>'retired'`, tenant, device, update.SiteID, update.Lifecycle, nextHash)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if nextHash != nil || (update.Lifecycle != "" && update.Lifecycle != "active") {
		_, err = tx.ExecContext(ctx, `UPDATE device_state SET connected=false,last_seen_at=NULL,updated_at=now() WHERE tenant_id=$1 AND device_id=$2`, tenant, device)
		if err != nil {
			return err
		}
	}
	if update.Lifecycle == "retired" {
		if err := ota.RetireDevice(ctx, tx, tenant, device); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `WITH closed AS (
			UPDATE fleet_alarms SET retired_at=statement_timestamp()
			WHERE tenant_id=$1 AND device_id=$2 AND recovered_at IS NULL AND retired_at IS NULL
			RETURNING id,tenant_id,device_id,rule_id,retired_at)
			INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body)
			SELECT c.tenant_id,c.id,'retired',jsonb_build_object('alarmId',c.id,'tenantId',c.tenant_id,'deviceId',c.device_id,
				'metric',r.metric,'productId',r.product_id,'at',c.retired_at,'reason','device_retired')
			FROM closed c JOIN fleet_rules r ON r.id=c.rule_id`, tenant, device)
		if err != nil {
			return err
		}
	}
	if update.Revoke || update.Lifecycle == "disabled" || update.Lifecycle == "retired" {
		// An admitted publish might already have reached the broker. Keep its
		// ACK path open, but never submit another delivery after revocation.
		if _, err := tx.ExecContext(ctx, `UPDATE commands SET delivery_revoked=true WHERE tenant_id=$1 AND device_id=$2
			AND status IN ('created','published') AND delivery_attempt>0`, tenant, device); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `WITH canceled AS (
			UPDATE commands SET status='failed',updated_at=now() WHERE tenant_id=$1 AND device_id=$2
			AND status IN ('created','published') AND delivery_attempt=0 RETURNING id)
			INSERT INTO command_events(command_id,event_type,detail)
			SELECT id,'failed','{"reason":"device_access_disabled"}'::jsonb FROM canceled`, tenant, device)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func ValidFleetFilter(filter string) bool {
	return filter == "" || strings.TrimSpace(filter) == filter && validFleetID(filter)
}
