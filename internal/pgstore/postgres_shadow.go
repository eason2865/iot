package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"iot/internal/contracts"
)

func (s *PostgresStore) FleetShadow(ctx context.Context, tenant, device string) (contracts.DeviceShadow, error) {
	return s.readShadow(ctx, tenant, device, false)
}

func (s *PostgresStore) DeviceShadow(ctx context.Context, tenant, device string) (contracts.DeviceShadow, error) {
	return s.readShadow(ctx, tenant, device, true)
}

func (s *PostgresStore) readShadow(ctx context.Context, tenant, device string, deviceAccess bool) (contracts.DeviceShadow, error) {
	var value contracts.DeviceShadow
	var desired, reported []byte
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(sh.version,0),COALESCE(sh.desired,'{}'),COALESCE(sh.reported_version,0),
		COALESCE(sh.reported,'{}'),COALESCE(sh.version>0 AND sh.version=sh.reported_version AND sh.desired=sh.reported,false)
		FROM devices d LEFT JOIN device_shadows sh USING (tenant_id,device_id) WHERE d.tenant_id=$1 AND d.device_id=$2
		AND (NOT $3 OR (d.lifecycle='active' AND d.secret_hash<>'' AND NOT EXISTS (
			SELECT 1 FROM device_modbus_access a WHERE a.tenant_id=d.tenant_id AND a.device_id=d.device_id)))`, tenant, device, deviceAccess).
		Scan(&value.Version, &desired, &value.ReportedVersion, &reported, &value.InSync)
	if errors.Is(err, sql.ErrNoRows) {
		return value, contracts.ErrNotFound
	}
	if err != nil {
		return value, err
	}
	if err := json.Unmarshal(desired, &value.Desired); err != nil {
		return value, err
	}
	if err := json.Unmarshal(reported, &value.Reported); err != nil {
		return value, err
	}
	return value, nil
}

func (s *PostgresStore) SetDesiredShadow(ctx context.Context, tenant, device string, version int64, settings contracts.ShadowSettings) error {
	return s.updateShadow(ctx, tenant, device, version, settings, `UPDATE device_shadows SET desired=$4,version=version+CASE WHEN desired=$4 THEN 0 ELSE 1 END
		WHERE tenant_id=$1 AND device_id=$2 AND version=$3`)
}

func (s *PostgresStore) ReportShadow(ctx context.Context, tenant, device string, version int64, settings contracts.ShadowSettings) error {
	if version == 0 {
		return contracts.ErrInvalidPayload
	}
	return s.updateShadow(ctx, tenant, device, version, settings, `UPDATE device_shadows SET reported_version=$3,reported=$4
		WHERE tenant_id=$1 AND device_id=$2 AND version=$3`)
}

func (s *PostgresStore) updateShadow(ctx context.Context, tenant, device string, version int64, settings contracts.ShadowSettings, query string) error {
	if version < 0 || !settings.Valid() {
		return contracts.ErrInvalidPayload
	}
	body, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := requireDownlink(ctx, tx, tenant, device); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO device_shadows(tenant_id,device_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, tenant, device); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, query, tenant, device, version, body)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return contracts.ErrConfigConflict
	}
	return tx.Commit()
}
