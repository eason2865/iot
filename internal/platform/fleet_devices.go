package platform

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"

	"iot/internal/alarm"
	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/ota"
)

type FleetDevice struct {
	Revision     int64      `json:"revision"`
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

func (s *PostgresStore) ImportFleetDevices(ctx context.Context, tenant string, devices []FleetRegistration) error {
	if len(devices) == 0 || len(devices) > 20 {
		return contracts.ErrInvalidPayload
	}
	// Every concurrent batch acquires unique-index locks in device order.
	devices = slices.Clone(devices)
	slices.SortFunc(devices, func(a, b FleetRegistration) int { return strings.Compare(a.DeviceID, b.DeviceID) })
	hashes := make([]string, len(devices))
	seen := make(map[string]bool, len(devices))
	for i, row := range devices {
		if !contracts.IsValidTopicPart(row.DeviceID) || !contracts.IsValidTopicPart(row.SiteID) || seen[row.DeviceID] {
			return contracts.ErrInvalidPayload
		}
		if contracts.ValidateProductID(row.ProductID) != nil {
			return contracts.ErrInvalidPayload
		}
		hash, err := device.HashSecret(row.Secret)
		if err != nil {
			return contracts.ErrInvalidPayload
		}
		seen[row.DeviceID], hashes[i] = true, hash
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
	for i, row := range devices {
		d := Device{TenantID: tenant, DeviceID: row.DeviceID, ProductID: row.ProductID}
		if _, err := insertDevice(ctx, tx, d, row.SiteID, hashes[i]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

const fleetDeviceSelect = `SELECT d.device_id,d.product_id,d.site_id,d.model_version,d.lifecycle,d.secret_hash='',st.last_seen_at,d.registry_revision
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
	err := row.Scan(&d.DeviceID, &d.ProductID, &d.SiteID, &d.ModelVersion, &d.Lifecycle, &d.Revoked, &d.LastSeen, &d.Revision)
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

func (s *PostgresStore) UpdateFleetDevice(ctx context.Context, tenant, id string, update device.Update) error {
	change, err := update.Prepare()
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := change.Apply(ctx, tx, tenant, id); err != nil {
		if errors.Is(err, device.ErrRevisionConflict) {
			return ErrConfigConflict
		}
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if change.Withdrawn() {
		if err := ota.WithdrawDevice(ctx, tx, tenant, id); err != nil {
			return err
		}
		if err := alarm.WithdrawDevice(ctx, tx, tenant, id, update.Lifecycle == "retired"); err != nil {
			return err
		}
		if err := command.RevokeDevice(ctx, tx, tenant, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func ValidFleetFilter(filter string) bool {
	return filter == "" || contracts.IsValidTopicPart(filter)
}
