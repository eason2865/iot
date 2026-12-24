package postgres

import (
	"context"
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

const pageSize = 50

func (s *Store) ListFirmware(ctx context.Context, tenant, after string) (*domain.Page[domain.Release], error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,manifest FROM ota_firmware WHERE tenant=$1 AND id>$2 ORDER BY id LIMIT 51`, tenant, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := new(domain.Page[domain.Release])
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = out.Items[pageSize-1].ID
			break
		}
		e := domain.Release{}
		var raw []byte
		if err = rows.Scan(&e.ID, &raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &e.Firmware); err != nil {
			return nil, err
		}
		out.Items = append(out.Items, e)
	}
	return out, rows.Err()
}

func (s *Store) ListInventory(ctx context.Context, tenant, after string) (*domain.Page[domain.Device], error) {
	rows, err := s.db.QueryContext(ctx, otaModels+`SELECT i.device,d.product_id,i.hardware,i.version FROM ota_inventory i JOIN devices d ON (d.tenant_id,d.device_id)=(i.tenant,i.device)`+boundOTAModel+`WHERE i.tenant=$1 AND i.device>$3 AND `+eligibleDevice+` ORDER BY i.device LIMIT 51`, tenant, s.builtinModels, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := new(domain.Page[domain.Device])
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = out.Items[pageSize-1].Device
			break
		}
		d := domain.Device{}
		if err = rows.Scan(&d.Device, &d.Product, &d.Hardware, &d.Version); err != nil {
			return nil, err
		}
		out.Items = append(out.Items, d)
	}
	return out, rows.Err()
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
