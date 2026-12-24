package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	commandpg "iot/internal/command/postgres"
	"iot/internal/ota/application"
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

type deviceTx struct {
	ctx                     context.Context
	tx                      *sql.Tx
	tenant, device, product string
}

func (s *Store) WithDevice(ctx context.Context, tenant, id string, run func(application.DeviceTx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	product, err := s.deviceProduct(ctx, tx, tenant, id)
	if err != nil {
		return err
	}
	if err := run(deviceTx{ctx, tx, tenant, id, product}); err != nil {
		return err
	}
	return tx.Commit()
}

func (x deviceTx) PollTarget(in domain.Device) (*domain.Offer, error) {
	ctx, tx, t, d := x.ctx, x.tx, x.tenant, x.device
	_, err := tx.ExecContext(ctx, `INSERT INTO ota_inventory(tenant,device,hardware,version) VALUES($1,$2,$3,$4) ON CONFLICT(tenant,device) DO UPDATE SET hardware=EXCLUDED.hardware,version=EXCLUDED.version WHERE (ota_inventory.hardware,ota_inventory.version)<>(EXCLUDED.hardware,EXCLUDED.version)`, t, d, in.Hardware, in.Version)
	if err != nil {
		return nil, err
	}
	var j string
	err = tx.QueryRowContext(ctx, `SELECT job FROM ota_targets WHERE tenant=$1 AND device=$2 AND status IN ('ready','downloading','installing')`, t, d).Scan(&j)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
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
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	offer := domain.Offer{Product: x.product, Rollout: state, Notification: notification.String, Assignment: domain.Assignment{Job: j, Status: phase, Deadline: deadline}}
	if err := json.Unmarshal(raw, &offer.Firmware); err != nil {
		return nil, err
	}
	return &offer, nil
}

func (x deviceTx) RevokeNotice(id string) error {
	return commandpg.RevokeIDs(x.ctx, x.tx, x.tenant, []string{id}, "ota_target_polled")
}
func (x deviceTx) FailTarget(job string) error {
	_, err := x.tx.ExecContext(x.ctx, `UPDATE ota_targets SET status='failed',detail='设备兼容条件或签名信任已变化' WHERE tenant=$1 AND job=$2 AND device=$3`, x.tenant, job, x.device)
	return err
}

func (x deviceTx) Download(job string) (time.Time, error) {
	var deadline time.Time
	err := x.tx.QueryRowContext(x.ctx, `UPDATE ota_targets SET status='downloading',notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3 AND status='ready' AND deadline>clock_timestamp() RETURNING deadline`, x.tenant, job, x.device).Scan(&deadline)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	return deadline, err
}

func (x deviceTx) ReportTarget(job string) (domain.TargetState, error) {
	ctx, tx, t, d := x.ctx, x.tx, x.tenant, x.device
	// Acquire the inventory lock before the rollout lock, as in PollOTA.
	var hardware string
	err := tx.QueryRowContext(ctx, `SELECT hardware FROM ota_inventory WHERE tenant=$1 AND device=$2 FOR UPDATE`, t, d).Scan(&hardware)
	if err != nil {
		return domain.TargetState{}, dbError(err)
	}
	var version, requiredHardware string
	err = tx.QueryRowContext(ctx, `SELECT f.version,f.hardware FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE r.tenant=$1 AND r.id=$2 FOR UPDATE OF r`, t, job).Scan(&version, &requiredHardware)
	if err != nil {
		return domain.TargetState{}, dbError(err)
	}
	var phase, detail string
	var expired bool
	err = tx.QueryRowContext(ctx, `WITH target AS MATERIALIZED (
 SELECT status,detail,deadline FROM ota_targets WHERE tenant=$1 AND job=$2 AND device=$3 FOR UPDATE
 ) SELECT status,detail,coalesce(deadline<=clock_timestamp(),false) FROM target`, t, job, d).Scan(&phase, &detail, &expired)
	if err != nil {
		return domain.TargetState{}, dbError(err)
	}

	state := domain.TargetState{Phase: phase, Detail: detail, Hardware: hardware, RequiredHardware: requiredHardware, Version: version, Expired: expired}
	return state, nil
}

func (x deviceTx) RecordReport(in domain.Report) error {
	ctx, tx, t, d := x.ctx, x.tx, x.tenant, x.device
	updated, err := tx.ExecContext(ctx, `UPDATE ota_targets SET status=$4,detail=$5 WHERE tenant=$1 AND job=$2 AND device=$3 AND deadline>clock_timestamp()`, t, in.Job, d, in.Status, in.Detail)
	if err != nil {
		return err
	}
	if n, err := updated.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return domain.Conflict("任务已过期")
	}
	return nil
}

func (x deviceTx) UpdateVersion(version string) error {
	_, err := x.tx.ExecContext(x.ctx, `UPDATE ota_inventory SET version=$3 WHERE tenant=$1 AND device=$2`, x.tenant, x.device, version)
	return err
}

func (x deviceTx) Advance(job string) error {
	return advance(x.ctx, x.tx, x.tenant, job)
}
