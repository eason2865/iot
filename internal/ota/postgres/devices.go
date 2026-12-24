package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	commandpg "iot/internal/command/postgres"
	"iot/internal/ota/domain"
)

func (s *Store) deviceProduct(ctx context.Context, tx *sql.Tx, tenant, device string) (string, error) {
	var product string
	err := tx.QueryRowContext(ctx, otaModels+`SELECT d.product_id FROM devices d`+boundOTAModel+`WHERE tenant_id=$1 AND device_id=$3 AND `+eligibleDevice+` FOR SHARE OF d`, tenant, s.builtinModels, device).Scan(&product)
	if errors.Is(err, sql.ErrNoRows) {
		return "", domain.ErrUnsupported
	}
	return product, err
}

func (s *Store) Poll(ctx context.Context, t string, in domain.Device, trusted func(domain.Firmware) bool) (*domain.Assignment, error) {
	d := in.Device
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	product, err := s.deviceProduct(ctx, tx, t, d)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO ota_inventory(tenant,device,hardware,version) VALUES($1,$2,$3,$4) ON CONFLICT(tenant,device) DO UPDATE SET hardware=EXCLUDED.hardware,version=EXCLUDED.version WHERE (ota_inventory.hardware,ota_inventory.version)<>(EXCLUDED.hardware,EXCLUDED.version)`, t, d, in.Hardware, in.Version)
	if err != nil {
		return nil, err
	}
	var j string
	err = tx.QueryRowContext(ctx, `SELECT job FROM ota_targets WHERE tenant=$1 AND device=$2 AND status IN ('ready','downloading','installing')`, t, d).Scan(&j)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, tx.Commit()
	}
	if err != nil {
		return nil, err
	}
	var state string
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT r.status,f.manifest FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE r.tenant=$1 AND r.id=$2 FOR UPDATE OF r`, t, j).Scan(&state, &raw)
	if err != nil {
		return nil, err
	}
	var phase string
	var notification sql.NullString
	var deadline time.Time
	err = tx.QueryRowContext(ctx, `WITH target AS MATERIALIZED (SELECT status,deadline,notification_command_id FROM ota_targets WHERE tenant=$1 AND job=$2 AND device=$3 FOR UPDATE) SELECT status,deadline,notification_command_id FROM target WHERE deadline>clock_timestamp()`, t, j, d).Scan(&phase, &deadline, &notification)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, tx.Commit()
	}
	if err != nil {
		return nil, err
	}
	if phase != "downloading" && phase != "installing" && (phase != "ready" || state != "running") {
		return nil, tx.Commit()
	}
	if phase == "ready" && notification.Valid {
		if err := commandpg.RevokeIDs(ctx, tx, t, []string{notification.String}, "ota_target_polled"); err != nil {
			return nil, err
		}
	}
	f := new(domain.Firmware)
	if err = json.Unmarshal(raw, f); err != nil {
		return nil, err
	}

	if product != f.Product || in.Hardware != f.Hardware || (in.Version != f.FromVersion && !(phase == "installing" && in.Version == f.Version)) || !trusted(*f) {
		_, err = tx.ExecContext(ctx, `UPDATE ota_targets SET status='failed',detail='设备兼容条件或签名信任已变化' WHERE tenant=$1 AND job=$2 AND device=$3`, t, j, d)
		if err != nil {
			return nil, err
		}
		if err = advance(ctx, tx, t, j); err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	if phase == "ready" {
		phase = "downloading"
		err = tx.QueryRowContext(ctx, `UPDATE ota_targets SET status='downloading',notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3 AND status='ready' AND deadline>clock_timestamp() RETURNING deadline`, t, j, d).Scan(&deadline)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, tx.Commit()
		}
		if err != nil {
			return nil, err
		}
	}
	return &domain.Assignment{Job: j, Firmware: *f, Deadline: deadline, Status: phase}, tx.Commit()
}

func (s *Store) Report(ctx context.Context, in domain.Report) error {
	t, d := in.Tenant, in.Device
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = s.deviceProduct(ctx, tx, t, d); err != nil {
		return err
	}
	// Acquire the inventory lock before the rollout lock, as in PollOTA.
	var hardware string
	err = tx.QueryRowContext(ctx, `SELECT hardware FROM ota_inventory WHERE tenant=$1 AND device=$2 FOR UPDATE`, t, d).Scan(&hardware)
	if err != nil {
		return dbError(err)
	}
	var version, requiredHardware string
	err = tx.QueryRowContext(ctx, `SELECT f.version,f.hardware FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE r.tenant=$1 AND r.id=$2 FOR UPDATE OF r`, t, in.Job).Scan(&version, &requiredHardware)
	if err != nil {
		return dbError(err)
	}
	var phase, detail string
	var expired bool
	err = tx.QueryRowContext(ctx, `WITH target AS MATERIALIZED (
 SELECT status,detail,deadline FROM ota_targets WHERE tenant=$1 AND job=$2 AND device=$3 FOR UPDATE
 ) SELECT status,detail,coalesce(deadline<=clock_timestamp(),false) FROM target`, t, in.Job, d).Scan(&phase, &detail, &expired)
	if err != nil {
		return dbError(err)
	}

	state := domain.TargetState{Phase: phase, Detail: detail, Hardware: hardware, RequiredHardware: requiredHardware, Version: version, Expired: expired}
	if change, err := state.Accept(in); err != nil || !change {
		return err
	}
	updated, err := tx.ExecContext(ctx, `UPDATE ota_targets SET status=$4,detail=$5 WHERE tenant=$1 AND job=$2 AND device=$3 AND deadline>clock_timestamp()`, t, in.Job, d, in.Status, in.Detail)
	if err != nil {
		return err
	}
	if n, err := updated.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return domain.Conflict("任务已过期")
	}
	if in.Status == "succeeded" {
		_, err = tx.ExecContext(ctx, `UPDATE ota_inventory SET version=$3 WHERE tenant=$1 AND device=$2`, t, d, in.RunningVersion)
		if err != nil {
			return err
		}
	}
	if err = advance(ctx, tx, t, in.Job); err != nil {
		return err
	}
	return tx.Commit()
}
