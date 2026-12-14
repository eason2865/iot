package platform

import (
	"context"
	"database/sql"
	"fmt"

	"iot/internal/device"

	"iot/internal/contracts"
)

func (s *PostgresStore) CreateTenantContext(ctx context.Context, t Tenant) (Tenant, error) {
	if err := contracts.ValidateTenantName(t.Name); err != nil {
		return Tenant{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if !contracts.IsValidTenantID(t.ID) {
		return Tenant{}, contracts.ErrInvalidTopicPart
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $2)`, t.ID, t.Name)
	if err != nil {
		return Tenant{}, translateSQLError(err, "tenant")
	}
	return t, nil
}

func (s *PostgresStore) ListTenantsPageContext(ctx context.Context, page PageRequest) ([]Tenant, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := NormalizePageRequest(page.Size, page.Cursor)
	if err != nil {
		return nil, "", err
	}
	parts, err := decodeCursor(page.Cursor, 1)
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
	var out []Tenant
	for rows.Next() {
		var item Tenant
		if err := rows.Scan(&item.ID, &item.Name); err != nil {
			return nil, "", err
		}
		accepted, err := budget.accept(tenantListBytes(item), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = encodeCursor(last.ID)
			break
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

func (s *PostgresStore) ListDevicesPageContext(ctx context.Context, page PageRequest) ([]Device, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := NormalizeListRequest(page, "devices")
	if err != nil {
		return nil, "", err
	}
	afterTenant, afterDevice, err := decodeDeviceCursor(page.Cursor)
	if err != nil {
		return nil, "", err
	}
	if afterTenant != "" && afterTenant != page.TenantID {
		return nil, "", errInvalidCursor
	}
	rows, err := s.db.QueryContext(ctx, `SELECT tenant_id,device_id,product_id,created_at FROM devices
 WHERE tenant_id=$1 AND device_id>$2 ORDER BY device_id ASC LIMIT $3`, page.TenantID, afterDevice, page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	next := ""
	var budget responsePageBudget
	var out []Device
	for rows.Next() {
		var item Device
		if err := rows.Scan(&item.TenantID, &item.DeviceID, &item.ProductID, &item.CreatedAt); err != nil {
			return nil, "", err
		}
		accepted, err := budget.accept(deviceListBytes(item), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = encodeDeviceCursor(last.TenantID, last.DeviceID)
			break
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

func (s *PostgresStore) CreateDeviceContext(ctx context.Context, d Device) (Device, error) {
	if err := contracts.ValidateProductID(d.ProductID); err != nil {
		return Device{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if !contracts.IsValidTenantID(d.TenantID) || !contracts.IsValidTopicPart(d.DeviceID) {
		return Device{}, contracts.ErrInvalidTopicPart
	}
	hash, err := device.HashSecret(d.Secret)
	if err != nil {
		return Device{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Device{}, err
	}
	defer tx.Rollback()
	d, err = insertDevice(ctx, tx, d, "", hash)
	if err != nil {
		return Device{}, err
	}
	if err := tx.Commit(); err != nil {
		return Device{}, err
	}
	return d, nil
}

// Every registration starts with an offline status in the same transaction.
func insertDevice(ctx context.Context, tx *sql.Tx, d Device, site, hash string) (Device, error) {
	model, err := lookupProductModel(ctx, tx, d.TenantID, d.ProductID, -1)
	if err != nil {
		return Device{}, err
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO devices (tenant_id, device_id, product_id, site_id, secret_hash, model_version)
		SELECT id,$2,$3,$4,$5,$6 FROM tenants WHERE id=$1 RETURNING created_at`,
		d.TenantID, d.DeviceID, d.ProductID, site, hash, model.Version).Scan(&d.CreatedAt)
	if err == sql.ErrNoRows {
		return Device{}, fmt.Errorf("tenant %w", ErrNotFound)
	}
	if err != nil {
		return Device{}, translateSQLError(err, "device")
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO device_state (tenant_id, device_id) VALUES ($1,$2)`, d.TenantID, d.DeviceID); err != nil {
		return Device{}, err
	}
	d.Secret = ""
	return d, nil
}

func (s *PostgresStore) GetDeviceContext(ctx context.Context, tenantID, deviceID string) (Device, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var d Device
	err := s.db.QueryRowContext(ctx, `SELECT tenant_id, device_id, product_id, created_at FROM devices WHERE tenant_id = $1 AND device_id = $2`,
		tenantID, deviceID).Scan(&d.TenantID, &d.DeviceID, &d.ProductID, &d.CreatedAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return Device{}, ErrNotFound
		}
		return Device{}, err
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

func (s *PostgresStore) GetDeviceStatusContext(ctx context.Context, tenantID, deviceID string) (DeviceStatus, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var status DeviceStatus
	var lastSeen sql.NullTime
	err := s.db.QueryRowContext(ctx, `SELECT tenant_id, device_id, connected AND ($3::interval <= interval '0' OR last_seen_at >= statement_timestamp()-$3::interval OR last_seen_at IS NULL), last_seen_at FROM device_state WHERE tenant_id = $1 AND device_id = $2`,
		tenantID, deviceID, s.ttl.String()).Scan(&status.TenantID, &status.DeviceID, &status.Online, &lastSeen)
	if err != nil {
		if err == sql.ErrNoRows {
			return DeviceStatus{}, ErrNotFound
		}
		return DeviceStatus{}, err
	}
	if lastSeen.Valid {
		status.LastSeenAt = lastSeen.Time
	}
	return status, nil
}

type activeDevice struct {
	product           string
	version           int
	activationVersion int64
}

func requireDevice(ctx context.Context, tx *sql.Tx, tenantID, deviceID string) (activeDevice, error) {
	var d activeDevice
	err := tx.QueryRowContext(ctx, `SELECT product_id,model_version,activation_version FROM devices WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>'' FOR SHARE`, tenantID, deviceID).Scan(&d.product, &d.version, &d.activationVersion)
	if err == sql.ErrNoRows {
		err = fmt.Errorf("active device %w", ErrNotFound)
	}
	return d, err
}
