package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"iot/internal/contracts"
	"iot/internal/ota"
)

var ErrConfigConflict = errors.New("configuration version conflict")

var ErrReadOnlyProtocol = errors.New("device protocol supports telemetry only")

type accessConflict string

func (e accessConflict) Error() string { return string(e) }
func (e accessConflict) Unwrap() error { return ErrConfigConflict }

func (s *PostgresStore) DeviceAccess(ctx context.Context, tenant, device string) (contracts.AccessProfile, error) {
	var p contracts.AccessProfile
	var registers []byte
	err := s.db.QueryRowContext(ctx, `SELECT d.access_revision,d.product_id,COALESCE(a.unit_id,0),a.registers
		FROM devices d LEFT JOIN device_modbus_access a USING (tenant_id,device_id)
		WHERE d.tenant_id=$1 AND d.device_id=$2`, tenant, device).Scan(&p.Revision, &p.ProductID, &p.UnitID, &registers)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	if err != nil {
		return p, err
	}
	p.Protocol = contracts.ProtocolMQTT
	if p.UnitID != 0 {
		p.Protocol = contracts.ProtocolModbusTCP
		err = json.Unmarshal(registers, &p.Registers)
	}
	return p, err
}

func (s *PostgresStore) SetDeviceAccess(ctx context.Context, tenant, device string, p contracts.AccessProfile) error {
	if err := p.Validate(); err != nil {
		return contracts.ErrInvalidPayload
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var product string
	var revision int64
	var version int
	err = tx.QueryRowContext(ctx, `SELECT access_revision,product_id,model_version FROM devices WHERE tenant_id=$1 AND device_id=$2 AND lifecycle <> 'retired' FOR UPDATE`, tenant, device).Scan(&revision, &product, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if revision != p.Revision {
		return accessConflict("接入配置已更新，请重新读取后保存")
	}
	if p.ProductID != product {
		return contracts.ErrInvalidPayload
	}
	if len(p.Registers) > 0 && version > 0 {
		model, err := lookupProductModel(ctx, tx, tenant, product, version)
		if err != nil {
			return err
		}
		for _, reg := range p.Registers {
			if _, ok := model.FindMetric(reg.Metric); !ok {
				return contracts.ErrInvalidPayload
			}
		}
	}
	if p.Protocol == contracts.ProtocolMQTT {
		_, err = tx.ExecContext(ctx, `DELETE FROM device_modbus_access WHERE tenant_id=$1 AND device_id=$2`, tenant, device)
	} else {
		if err := checkOTAAccessChange(ctx, tx, tenant, device); err != nil {
			return err
		}
		var pending bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM commands WHERE tenant_id=$1 AND device_id=$2 AND status IN ('created','published','sent'))`, tenant, device).Scan(&pending)
		if err != nil {
			return err
		}
		if pending {
			return accessConflict("设备有待完成的下行命令，请在命令结束后切换协议")
		}
		var registers []byte
		registers, err = json.Marshal(p.Registers)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO device_modbus_access(tenant_id,device_id,unit_id,registers)
			VALUES($1,$2,$3,$4) ON CONFLICT (tenant_id,device_id)
			DO UPDATE SET unit_id=EXCLUDED.unit_id,registers=EXCLUDED.registers`, tenant, device, p.UnitID, registers)
	}
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE devices SET access_revision=access_revision+1 WHERE tenant_id=$1 AND device_id=$2`, tenant, device); err != nil {
		return err
	}
	return tx.Commit()
}

// Call with the device locked so enrollment and capability changes cannot interleave.
func checkOTAAccessChange(ctx context.Context, tx *sql.Tx, tenant, device string) error {
	job, err := ota.ActiveDeviceJob(ctx, tx, tenant, device)
	if err != nil {
		return err
	}
	if job != "" {
		return accessConflict(fmt.Sprintf("OTA 任务 %s 尚未结束", job))
	}
	return nil
}

// Serialize capability checks with SetDeviceAccess before creating downlink work.
const lockDownlinkDevice = `SELECT true FROM devices WHERE tenant_id=$1 AND device_id=$2 AND lifecycle='active' AND secret_hash<>'' FOR SHARE`

func requireDownlink(ctx context.Context, tx *sql.Tx, tenant, device string) error {
	return checkDownlink(ctx, tx, tenant, device, lockDownlinkDevice)
}

func checkDownlink(ctx context.Context, tx *sql.Tx, tenant, device, lockQuery string) error {
	var active bool
	if err := tx.QueryRowContext(ctx, lockQuery, tenant, device).Scan(&active); err != nil {
		if err == sql.ErrNoRows {
			return fmt.Errorf("active device %w", ErrNotFound)
		}
		return err
	}
	var readOnly bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM device_modbus_access WHERE tenant_id=$1 AND device_id=$2)`, tenant, device).Scan(&readOnly)
	if err == nil && readOnly {
		return ErrReadOnlyProtocol
	}
	return err
}
