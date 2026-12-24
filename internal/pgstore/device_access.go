package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"iot/internal/contracts"
	"iot/internal/device"
	deviceapp "iot/internal/device/application"
	otapg "iot/internal/ota/postgres"
	"iot/internal/productmodel"
)

func (s *PostgresStore) DeviceAccess(ctx context.Context, tenant, device string) (contracts.AccessProfile, error) {
	var p contracts.AccessProfile
	var registers []byte
	err := s.db.QueryRowContext(ctx, `SELECT d.access_revision,d.product_id,COALESCE(a.unit_id,0),a.registers
		FROM devices d LEFT JOIN device_modbus_access a USING (tenant_id,device_id)
		WHERE d.tenant_id=$1 AND d.device_id=$2`, tenant, device).Scan(&p.Revision, &p.ProductID, &p.UnitID, &registers)
	if errors.Is(err, sql.ErrNoRows) {
		return p, contracts.ErrNotFound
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
	return deviceapp.Configure(ctx, s.withDevice, tenant, device, p)
}

func (t deviceTx) LockAccess() (device.Binding, error) {
	var b device.Binding
	err := t.tx.QueryRowContext(t.ctx, `SELECT access_revision,product_id,model_version FROM devices WHERE tenant_id=$1 AND device_id=$2 AND lifecycle <> 'retired' FOR UPDATE`, t.tenant, t.id).Scan(&b.Revision, &b.Product, &b.Version)
	if errors.Is(err, sql.ErrNoRows) {
		err = contracts.ErrNotFound
	}
	return b, err
}

func (t deviceTx) Model(b device.Binding) (productmodel.Model, error) {
	return lookupProductModel(t.ctx, t.tx, t.tenant, b.Product, b.Version)
}
func (t deviceTx) ActiveJob() (string, error) {
	return otapg.ActiveDeviceJob(t.ctx, t.tx, t.tenant, t.id)
}
func (t deviceTx) PendingCommands() (bool, error) {
	var pending bool
	err := t.tx.QueryRowContext(t.ctx, `SELECT EXISTS(SELECT 1 FROM commands WHERE tenant_id=$1 AND device_id=$2 AND status IN ('created','published','sent'))`, t.tenant, t.id).Scan(&pending)
	return pending, err
}

func (t deviceTx) SaveAccess(p contracts.AccessProfile) error {
	ctx, tx, tenant, device := t.ctx, t.tx, t.tenant, t.id
	var err error
	if p.Protocol == contracts.ProtocolMQTT {
		_, err = tx.ExecContext(ctx, `DELETE FROM device_modbus_access WHERE tenant_id=$1 AND device_id=$2`, tenant, device)
	} else {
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
			return fmt.Errorf("active device %w", contracts.ErrNotFound)
		}
		return err
	}
	var readOnly bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM device_modbus_access WHERE tenant_id=$1 AND device_id=$2)`, tenant, device).Scan(&readOnly)
	if err == nil && readOnly {
		return contracts.ErrReadOnlyProtocol
	}
	return err
}
