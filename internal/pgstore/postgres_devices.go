package pgstore

import (
	"context"
	"database/sql"
	"fmt"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/readmodel"
)

func (s *PostgresStore) CreateTenantContext(ctx context.Context, t device.Tenant) (device.Tenant, error) {
	if err := contracts.ValidateTenantName(t.Name); err != nil {
		return device.Tenant{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if !contracts.IsValidTenantID(t.ID) {
		return device.Tenant{}, contracts.ErrInvalidTopicPart
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $2)`, t.ID, t.Name)
	if err != nil {
		return device.Tenant{}, translateSQLError(err, "tenant")
	}
	return t, nil
}

func (s *PostgresStore) ListTenantsPageContext(ctx context.Context, page readmodel.PageRequest) ([]device.Tenant, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := readmodel.NormalizePageRequest(page.Size, page.Cursor)
	if err != nil {
		return nil, "", err
	}
	parts, err := readmodel.DecodeCursor(page.Cursor, 1)
	if err != nil {
		return nil, "", err
	}
	after := ""
	if len(parts) == 1 {
		after = parts[0]
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, name FROM tenants WHERE id > $1 ORDER BY id LIMIT $2`, after, page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	next := ""
	var budget responsePageBudget
	var out []device.Tenant
	for rows.Next() {
		var item device.Tenant
		if err := rows.Scan(&item.ID, &item.Name); err != nil {
			return nil, "", err
		}
		accepted, err := budget.accept(tenantListBytes(item), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = readmodel.EncodeCursor(last.ID)
			break
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

func (s *PostgresStore) ListDevicesPageContext(ctx context.Context, page readmodel.PageRequest) ([]device.Device, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := readmodel.NormalizeListRequest(page, "devices")
	if err != nil {
		return nil, "", err
	}
	afterTenant, afterDevice, err := readmodel.DecodeDeviceCursor(page.Cursor)
	if err != nil {
		return nil, "", err
	}
	if afterTenant != "" && afterTenant != page.TenantID {
		return nil, "", readmodel.ErrInvalidCursor
	}
	rows, err := s.db.QueryContext(ctx, `SELECT tenant_id,device_id,product_id,created_at FROM devices
 WHERE tenant_id=$1 AND device_id>$2 ORDER BY device_id ASC LIMIT $3`, page.TenantID, afterDevice, page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	next := ""
	var budget responsePageBudget
	var out []device.Device
	for rows.Next() {
		var item device.Device
		if err := rows.Scan(&item.TenantID, &item.DeviceID, &item.ProductID, &item.CreatedAt); err != nil {
			return nil, "", err
		}
		accepted, err := budget.accept(deviceListBytes(item), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = readmodel.EncodeDeviceCursor(last.TenantID, last.DeviceID)
			break
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

func (s *PostgresStore) CreateDeviceContext(ctx context.Context, d device.Device) (device.Device, error) {
	if err := contracts.ValidateProductID(d.ProductID); err != nil {
		return device.Device{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if !contracts.IsValidTenantID(d.TenantID) || !contracts.IsValidTopicPart(d.DeviceID) {
		return device.Device{}, contracts.ErrInvalidTopicPart
	}
	hash, err := device.HashSecret(d.Secret)
	if err != nil {
		return device.Device{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return device.Device{}, err
	}
	defer tx.Rollback()
	d, err = insertDevice(ctx, tx, d, "", hash)
	if err != nil {
		return device.Device{}, err
	}
	if err := tx.Commit(); err != nil {
		return device.Device{}, err
	}
	return d, nil
}

// Every registration starts with an offline status in the same transaction.
func insertDevice(ctx context.Context, tx *sql.Tx, d device.Device, site, hash string) (device.Device, error) {
	model, err := latestProductModel(ctx, tx, d.TenantID, d.ProductID)
	if err != nil {
		return device.Device{}, err
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO devices (tenant_id, device_id, product_id, site_id, secret_hash, model_version)
		SELECT id,$2,$3,$4,$5,$6 FROM tenants WHERE id=$1 RETURNING created_at`,
		d.TenantID, d.DeviceID, d.ProductID, site, hash, model.Version).Scan(&d.CreatedAt)
	if err == sql.ErrNoRows {
		return device.Device{}, fmt.Errorf("tenant %w", contracts.ErrNotFound)
	}
	if err != nil {
		return device.Device{}, translateSQLError(err, "device")
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO device_state (tenant_id, device_id) VALUES ($1,$2)`, d.TenantID, d.DeviceID); err != nil {
		return device.Device{}, err
	}
	d.Secret = ""
	return d, nil
}

func (s *PostgresStore) GetDeviceContext(ctx context.Context, tenantID, deviceID string) (device.Device, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var d device.Device
	err := s.db.QueryRowContext(ctx, `SELECT tenant_id, device_id, product_id, created_at FROM devices WHERE tenant_id = $1 AND device_id = $2`,
		tenantID, deviceID).Scan(&d.TenantID, &d.DeviceID, &d.ProductID, &d.CreatedAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return device.Device{}, contracts.ErrNotFound
		}
		return device.Device{}, err
	}
	return d, nil
}

func (s *PostgresStore) AuthenticateDeviceContext(ctx context.Context, tenantID, deviceID, secret string) (bool, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var hash string
	if err := s.db.QueryRowContext(ctx, `SELECT secret_hash FROM devices WHERE tenant_id = $1 AND device_id = $2 AND lifecycle = 'active'`, tenantID, deviceID).Scan(&hash); err != nil {
		if err == sql.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	return device.VerifySecret(hash, secret), nil
}

func (s *PostgresStore) GetDeviceStatusContext(ctx context.Context, tenantID, deviceID string) (device.DeviceStatus, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var status device.DeviceStatus
	var lastSeen sql.NullTime
	err := s.db.QueryRowContext(ctx, `SELECT tenant_id, device_id, connected AND ($3::interval <= interval '0' OR last_seen_at >= statement_timestamp()-$3::interval OR last_seen_at IS NULL), last_seen_at FROM device_state WHERE tenant_id = $1 AND device_id = $2`,
		tenantID, deviceID, s.ttl.String()).Scan(&status.TenantID, &status.DeviceID, &status.Online, &lastSeen)
	if err != nil {
		if err == sql.ErrNoRows {
			return device.DeviceStatus{}, contracts.ErrNotFound
		}
		return device.DeviceStatus{}, err
	}
	if lastSeen.Valid {
		status.LastSeenAt = lastSeen.Time
	}
	return status, nil
}
