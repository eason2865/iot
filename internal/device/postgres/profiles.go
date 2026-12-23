package postgres

import (
	"context"
	"database/sql"
	"errors"

	"iot/internal/contracts"
	"iot/internal/device"
)

const fleetDeviceSelect = `SELECT d.device_id,d.product_id,d.site_id,d.model_version,d.lifecycle,d.secret_hash='',st.last_seen_at,d.registry_revision
    FROM devices d LEFT JOIN device_state st USING (tenant_id,device_id)`

func Profile(ctx context.Context, db *sql.DB, tenant, id string) (device.Profile, error) {
	d, err := scanFleetDevice(db.QueryRowContext(ctx, fleetDeviceSelect+` WHERE d.tenant_id=$1 AND d.device_id=$2`, tenant, id))
	if errors.Is(err, sql.ErrNoRows) {
		return device.Profile{}, contracts.ErrNotFound
	}
	return d, err
}

func scanFleetDevice(row interface{ Scan(...any) error }) (device.Profile, error) {
	var d device.Profile
	err := row.Scan(&d.DeviceID, &d.ProductID, &d.SiteID, &d.ModelVersion, &d.Lifecycle, &d.Revoked, &d.LastSeen, &d.Revision)
	return d, err
}

func Profiles(ctx context.Context, db *sql.DB, tenant, site, product, after string) ([]device.Profile, error) {
	rows, err := db.QueryContext(ctx, fleetDeviceSelect+`
 WHERE d.tenant_id=$1 AND ($2='' OR d.site_id=$2) AND ($3='' OR d.product_id=$3) AND d.device_id>$4
		ORDER BY d.device_id LIMIT 101`, tenant, site, product, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []device.Profile{}
	for rows.Next() {
		d, err := scanFleetDevice(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, d)
	}
	return result, rows.Err()
}
