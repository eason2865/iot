package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"iot/internal/ota/application"
	"iot/internal/ota/domain"
)

// Match the active-assignment and expiry indexes in 004_ota.sql.
const (
	assignedStatuses = "('queued','ready','downloading','installing')"
	timedStatuses    = "('ready','downloading','installing')"
)

type rolloutTx struct {
	ctx         context.Context
	tx          *sql.Tx
	tenant, job string
	models      modelVersions
}

func (s *Store) WithRollout(ctx context.Context, tenant, job string, fn func(application.Transaction) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(&rolloutTx{ctx, tx, tenant, job, s.builtinModels}); err != nil {
		return dbError(err)
	}
	return tx.Commit()
}

func (r *rolloutTx) Reserve(plan domain.Plan, fingerprint string) (string, error) {
	result, err := r.tx.ExecContext(r.ctx, `INSERT INTO ota_rollouts(tenant,id,firmware,request_hash,status,failure_limit,timeout_minutes) VALUES($1,$2,$3,$4,'running',$5,$6) ON CONFLICT(tenant,id) DO NOTHING`, r.tenant, r.job, plan.FirmwareID, fingerprint, plan.FailureLimit, plan.BatchTimeoutMinutes)
	if err != nil {
		return "", err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 0 {
		return "", err
	}
	var existing string
	err = r.tx.QueryRowContext(r.ctx, `SELECT request_hash FROM ota_rollouts WHERE tenant=$1 AND id=$2`, r.tenant, r.job).Scan(&existing)
	return existing, err
}

func (r *rolloutTx) Firmware(id string) (domain.Firmware, error) {
	var f domain.Firmware
	var raw []byte
	if err := r.tx.QueryRowContext(r.ctx, `SELECT manifest FROM ota_firmware WHERE tenant=$1 AND id=$2`, r.tenant, id).Scan(&raw); err != nil {
		return f, err
	}
	err := json.Unmarshal(raw, &f)
	return f, err
}

func (r *rolloutTx) Queue(in domain.Plan) (int64, error) {
	ctx, tx := r.ctx, r.tx
	// Array order specifies the canary and later batches. Insert in device order
	// so concurrent campaigns acquire overlapping unique-index entries consistently.
	// Take device locks in a separate statement so eligibility sees any access
	// changes committed while waiting for those locks under READ COMMITTED.
	if _, err := tx.ExecContext(ctx, `SELECT device_id FROM devices WHERE tenant_id=$1 AND device_id=ANY($2) ORDER BY device_id FOR SHARE`, r.tenant, in.Devices); err != nil {
		return 0, err
	}
	// Poll and report take inventory locks after the device lock. A fresh
	// statement below sees versions committed while we were waiting. Reject
	// missing inventory too: a concurrent first poll must not bypass this lock.
	var locked int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM (
 SELECT device FROM ota_inventory WHERE tenant=$1 AND device=ANY($2)
 ORDER BY device FOR SHARE) AS inventory`, r.tenant, in.Devices).Scan(&locked); err != nil || locked != len(in.Devices) {
		return 0, err
	}
	result, err := tx.ExecContext(ctx, otaModels+`INSERT INTO ota_targets(tenant,job,device,batch,status)
 SELECT $1,$3,d.device_id,1+((x.ordinal-1)/$6)::int,'queued' FROM unnest($5::text[]) WITH ORDINALITY x(device,ordinal)
 JOIN devices d ON d.tenant_id=$1 AND d.device_id=x.device
 `+boundOTAModel+`JOIN ota_inventory i ON (i.tenant,i.device)=(d.tenant_id,d.device_id)
 JOIN ota_firmware f ON f.tenant=$1 AND f.id=$4 AND (f.product,f.hardware,f.from_version)=(d.product_id,i.hardware,i.version)
 WHERE `+eligibleDevice+`
 ORDER BY d.device_id FOR SHARE OF d`, r.tenant, r.models, r.job, in.FirmwareID, in.Devices, in.BatchSize)
	if err != nil {
		return 0, dbError(err)
	}

	return result.RowsAffected()
}

func (r *rolloutTx) Activate(batch int) error { return Activate(r.ctx, r.tx, r.tenant, r.job, batch) }
func (r *rolloutTx) Lock() (string, int32, error) {
	var state string
	var rev int32
	err := r.tx.QueryRowContext(r.ctx, `SELECT status,revision FROM ota_rollouts WHERE tenant=$1 AND id=$2 FOR UPDATE`, r.tenant, r.job).Scan(&state, &rev)
	return state, rev, err
}

func (r *rolloutTx) CancelPending() error {
	_, err := closeTargets(r.ctx, r.tx, r.tenant, r.job, "ota_cancelled", `UPDATE ota_targets SET status='cancelled',notify_after=NULL WHERE tenant=$1 AND job=$2 AND status IN ('queued','ready')`)
	return err
}

func (r *rolloutTx) ChangeStatus(state string) error {
	_, err := r.tx.ExecContext(r.ctx, `UPDATE ota_rollouts r SET status=$3,revision=revision+1,acknowledged_failures=CASE WHEN $3='running' THEN (SELECT count(*) FROM ota_targets WHERE tenant=$1 AND job=$2 AND batch=r.batch AND status IN ('failed','expired')) ELSE acknowledged_failures END WHERE tenant=$1 AND id=$2`, r.tenant, r.job, state)
	return err
}

func (r *rolloutTx) Resume() error {
	if err := resumeNotifications(r.ctx, r.tx, r.tenant, r.job); err != nil {
		return err
	}
	return advance(r.ctx, r.tx, r.tenant, r.job)
}

func Activate(ctx context.Context, tx *sql.Tx, tenant, job string, batch int) error {
	_, err := tx.ExecContext(ctx, `UPDATE ota_targets t
 SET status='ready', notify_after=statement_timestamp(),
     deadline=statement_timestamp()+make_interval(mins=>r.timeout_minutes)
 FROM ota_rollouts r WHERE (t.tenant,t.job)=(r.tenant,r.id)
 AND t.tenant=$1 AND t.job=$2 AND t.batch=$3 AND t.status='queued'`, tenant, job, batch)
	return err
}

func ActiveDeviceJob(ctx context.Context, tx *sql.Tx, tenant, device string) (string, error) {
	var job string
	err := tx.QueryRowContext(ctx, `SELECT job FROM ota_targets WHERE tenant=$1 AND device=$2 AND status IN `+assignedStatuses, tenant, device).Scan(&job)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return job, err
}

// WithdrawDevice resolves the target while its device row is locked by the caller.
func WithdrawDevice(ctx context.Context, tx *sql.Tx, tenant, device string) error {
	var job string
	err := tx.QueryRowContext(ctx, `SELECT r.id FROM ota_rollouts r JOIN ota_targets t
 ON (r.tenant,r.id)=(t.tenant,t.job) WHERE t.tenant=$1 AND t.device=$2
 AND t.status IN `+assignedStatuses+` FOR UPDATE OF r`, tenant, device).Scan(&job)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE ota_targets SET
 status=CASE WHEN status='queued' THEN 'cancelled' ELSE 'failed' END,
 detail=CASE WHEN status IN ('downloading','installing') THEN '设备已失去升级资格，无法确认安装结果' ELSE '设备领取前已失去升级资格' END,
 notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3 AND status IN `+assignedStatuses, tenant, job, device)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return err
	}
	return advance(ctx, tx, tenant, job)
}

// All state transitions lock the rollout first, then its targets.
func advance(ctx context.Context, tx *sql.Tx, tenant, job string) error {
	var state string
	var batch, limit, ack int
	err := tx.QueryRowContext(ctx, `SELECT status,batch,failure_limit,acknowledged_failures FROM ota_rollouts WHERE tenant=$1 AND id=$2 FOR UPDATE`, tenant, job).Scan(&state, &batch, &limit, &ack)
	if err != nil {
		return err
	}
	// A paused rollout still accepts outcomes from devices already in flight.
	// Fence controls against the target snapshot returned by ReadRollout.
	if state == "paused" {
		_, err = tx.ExecContext(ctx, `UPDATE ota_rollouts SET revision=revision+1 WHERE tenant=$1 AND id=$2`, tenant, job)
		return err
	}
	if state != "running" {
		return nil
	}
	var failed, active, totalFailed int
	var next sql.NullInt32
	err = tx.QueryRowContext(ctx, `WITH current_batch AS (
 SELECT count(*) FILTER(WHERE status IN ('failed','expired')) AS failed,
        count(*) FILTER(WHERE status IN `+timedStatuses+`) AS active
 FROM ota_targets WHERE tenant=$1 AND job=$2 AND batch=$3
)
SELECT failed, active,
 CASE WHEN active=0 THEN (SELECT min(batch) FROM ota_targets WHERE tenant=$1 AND job=$2 AND status='queued') END,
 CASE WHEN active=0 THEN EXISTS(SELECT 1 FROM ota_targets WHERE tenant=$1 AND job=$2 AND status IN ('failed','expired','cancelled'))::int ELSE 0 END
FROM current_batch`, tenant, job, batch).Scan(&failed, &active, &next, &totalFailed)
	if err != nil {
		return err
	}
	progress := domain.Progress{Batch: batch, Acknowledged: ack, FailureLimit: limit, Failed: failed, Active: active, TotalFailed: totalFailed}
	if next.Valid {
		progress.NextBatch = int(next.Int32)
	}
	decision, changed := progress.Advance()
	if !changed {
		return nil
	}
	if decision.Batch != batch {
		if err = Activate(ctx, tx, tenant, job, decision.Batch); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE ota_rollouts SET status=$3,batch=$4,acknowledged_failures=$5,revision=revision+1 WHERE tenant=$1 AND id=$2`, tenant, job, decision.Status, decision.Batch, decision.Acknowledged)
	return err
}
