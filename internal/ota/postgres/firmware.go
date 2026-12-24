package postgres

import (
	"context"
	"database/sql"
	"encoding/json"

	"iot/internal/ota/domain"
)

func (s *Store) Publish(ctx context.Context, tenant, id string, f domain.Firmware) error {
	var enabled bool
	if err := s.db.QueryRowContext(ctx, otaModels+`SELECT EXISTS(SELECT 1 FROM ota_models WHERE product=$3)`, tenant, s.builtinModels, f.Product).Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return domain.ErrProduct
	}

	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO ota_firmware(tenant,id,product,hardware,from_version,version,manifest) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(tenant,id) DO UPDATE SET manifest=EXCLUDED.manifest
 WHERE ota_firmware.manifest=EXCLUDED.manifest`, tenant, id, f.Product, f.Hardware, f.FromVersion, f.Version, raw)
	if err != nil {
		return dbError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return domain.Conflict("该版本已登记不同签名，请使用新版本号发布")
	}
	return nil
}

func (s *Store) ListFirmware(ctx context.Context, tenant, after string) (*domain.Page[domain.Release], error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,manifest FROM ota_firmware WHERE tenant=$1 AND id>$2 ORDER BY id LIMIT $3`, tenant, after, pageSize+1)
	if err != nil {
		return nil, err
	}
	return readPage(rows, func(r *sql.Rows) (domain.Release, string, error) {
		var e domain.Release
		var raw []byte
		if err := r.Scan(&e.ID, &raw); err != nil {
			return e, "", err
		}
		err := json.Unmarshal(raw, &e.Firmware)
		return e, e.ID, err
	})
}

func (s *Store) ListInventory(ctx context.Context, f domain.InventoryFilter) (*domain.Page[domain.Device], error) {
	query := otaModels + `SELECT i.device,d.product_id,i.hardware,i.version FROM ota_inventory i
 JOIN devices d ON (d.tenant_id,d.device_id)=(i.tenant,i.device)` + boundOTAModel
	args := []any{f.Tenant, s.builtinModels, f.After, f.DevicePrefix, pageSize + 1}
	if f.FirmwareID != "" {
		query += ` JOIN ota_firmware f ON (f.tenant,f.id)=(i.tenant,$6)
   AND (f.product,f.hardware,f.from_version)=(d.product_id,i.hardware,i.version) `
		args = append(args, f.FirmwareID)
	}
	query += ` WHERE i.tenant=$1 AND i.device>$3 AND starts_with(i.device,$4) AND ` + eligibleDevice
	if f.FirmwareID != "" {
		query += ` AND NOT EXISTS(SELECT 1 FROM ota_targets t WHERE (t.tenant,t.device)=(i.tenant,i.device)
  AND t.status IN ('queued','ready','downloading','installing'))`
	}
	rows, err := s.db.QueryContext(ctx, query+` ORDER BY i.device LIMIT $5`, args...)
	if err != nil {
		return nil, err
	}
	return readPage(rows, func(r *sql.Rows) (domain.Device, string, error) {
		var d domain.Device
		err := r.Scan(&d.Device, &d.Product, &d.Hardware, &d.Version)
		return d, d.Device, err
	})
}

func (s *Store) DeviceFirmware(ctx context.Context, tenant, device string) (*domain.DeviceState, error) {
	out := new(domain.DeviceState)
	err := s.db.QueryRowContext(ctx, otaModels+`SELECT coalesce(i.hardware,''),coalesce(i.version,''),coalesce(last.job,''),coalesce(last.status,''),coalesce(last.version,'')
 FROM devices d`+boundOTAModel+`LEFT JOIN ota_inventory i ON (i.tenant,i.device)=(d.tenant_id,d.device_id)
 LEFT JOIN LATERAL (SELECT t.job,t.status,f.version FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE t.tenant=d.tenant_id AND t.device=d.device_id ORDER BY r.created_at DESC,r.id DESC LIMIT 1) last ON true
 WHERE d.tenant_id=$1 AND d.device_id=$3`, tenant, s.builtinModels, device).Scan(&out.Hardware, &out.Version, &out.LastJob, &out.Status, &out.TargetVersion)
	return out, dbError(err)
}
