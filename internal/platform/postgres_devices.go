package platform

import (
	"context"
	"database/sql"
	"fmt"
	"time"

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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Device{}, err
	}
	defer tx.Rollback()
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM tenants WHERE id = $1)`, d.TenantID).Scan(&exists); err != nil {
		return Device{}, err
	}
	if !exists {
		return Device{}, fmt.Errorf("tenant %w", ErrNotFound)
	}
	d.CreatedAt = time.Now().UTC()
	hash, err := HashDeviceSecret(d.Secret)
	if err != nil {
		return Device{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO devices (tenant_id, device_id, product_id, secret_hash, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $5)`,
		d.TenantID, d.DeviceID, d.ProductID, hash, d.CreatedAt)
	if err != nil {
		return Device{}, translateSQLError(err, "device")
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO device_state (tenant_id, device_id, connected, updated_at) VALUES ($1, $2, false, $3)
		ON CONFLICT (tenant_id, device_id) DO UPDATE SET updated_at = EXCLUDED.updated_at`,
		d.TenantID, d.DeviceID, d.CreatedAt)
	if err != nil {
		return Device{}, err
	}
	if err := tx.Commit(); err != nil {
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

func (s *PostgresStore) AuthenticateDevice(tenantID, deviceID, secret string) bool {
	return s.AuthenticateDeviceContext(context.Background(), tenantID, deviceID, secret)
}

func (s *PostgresStore) AuthenticateDeviceContext(ctx context.Context, tenantID, deviceID, secret string) bool {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var hash string
	if err := s.db.QueryRowContext(ctx, `SELECT secret_hash FROM devices WHERE tenant_id = $1 AND device_id = $2 AND lifecycle = 'active'`, tenantID, deviceID).Scan(&hash); err != nil {
		return false
	}
	return VerifyDeviceSecret(hash, secret)
}

func (s *PostgresStore) GetDeviceStatusContext(ctx context.Context, tenantID, deviceID string) (DeviceStatus, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var status DeviceStatus
	var lastSeen sql.NullTime
	err := s.db.QueryRowContext(ctx, `SELECT tenant_id, device_id, connected, last_seen_at FROM device_state WHERE tenant_id = $1 AND device_id = $2`,
		tenantID, deviceID).Scan(&status.TenantID, &status.DeviceID, &status.Online, &lastSeen)
	if err != nil {
		if err == sql.ErrNoRows {
			return DeviceStatus{}, ErrNotFound
		}
		return DeviceStatus{}, err
	}
	if lastSeen.Valid {
		status.LastSeenAt = lastSeen.Time
		if s.ttl > 0 && time.Since(lastSeen.Time) > s.ttl {
			status.Online = false
		}
	}
	return status, nil
}

func requireDevice(ctx context.Context, tx *sql.Tx, tenantID, deviceID string) (string, error) {
	var product string
	err := tx.QueryRowContext(ctx, `SELECT product_id FROM devices WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>'' FOR SHARE`, tenantID, deviceID).Scan(&product)
	if err == sql.ErrNoRows {
		err = fmt.Errorf("active device %w", ErrNotFound)
	}
	return product, err
}
