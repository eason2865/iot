package postgres

import (
	"context"
	"database/sql"
	"errors"

	"iot/internal/ota/domain"
)

const NotificationBacklogSQL = `SELECT 'ota_notify', count(*),
 greatest(0,extract(epoch from now()-min(t.deadline-make_interval(mins=>r.timeout_minutes))))
 FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE r.status='running' AND t.status='ready' AND t.notify_after IS NOT NULL AND t.deadline>now()`

func (s *Store) ClaimNotifications(ctx context.Context, limit int) ([]domain.Notification, error) {
	rows, err := s.db.QueryContext(ctx, `WITH due AS (
 SELECT t.tenant,t.job,t.device FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE r.status='running' AND t.status='ready' AND t.notify_after<=now() AND t.deadline>now()
 ORDER BY t.notify_after,t.deadline,t.tenant,t.job,t.device LIMIT $1 FOR UPDATE OF t SKIP LOCKED)
 UPDATE ota_targets t SET notify_after=now()+interval '1 minute' FROM due
 WHERE (t.tenant,t.job,t.device)=(due.tenant,due.job,due.device)
 RETURNING t.tenant,t.job,t.device,t.notify_after`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []domain.Notification
	for rows.Next() {
		var n domain.Notification
		if err := rows.Scan(&n.Tenant, &n.Job, &n.Device, &n.Lease); err != nil {
			return nil, err
		}
		batch = append(batch, n)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return batch, nil
}

func (s *Store) FinishNotification(ctx context.Context, n domain.Notification, failed bool) error {
	var retry any
	if failed {
		retry = "10 seconds"
	}
	_, err := s.db.ExecContext(ctx, `UPDATE ota_targets SET notify_after=now()+$5::interval
 WHERE tenant=$1 AND job=$2 AND device=$3 AND status='ready' AND notify_after=$4`, n.Tenant, n.Job, n.Device, n.Lease, retry)

	return err
}

func (s *Store) Expire(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var t, j string
	err = tx.QueryRowContext(ctx, `SELECT r.tenant,r.id FROM ota_targets t JOIN ota_rollouts r ON (t.tenant,t.job)=(r.tenant,r.id) WHERE t.status IN ('ready','downloading','installing') AND t.deadline<=now() ORDER BY t.deadline LIMIT 1 FOR UPDATE OF r SKIP LOCKED`).Scan(&t, &j)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	changed, err := closeTargets(ctx, tx, t, j, "ota_expired", `UPDATE ota_targets SET status='expired',detail='批次超时，未确认升级成功',notify_after=NULL WHERE tenant=$1 AND job=$2 AND status IN ('ready','downloading','installing') AND deadline<=now()`)
	if err != nil || !changed {
		return false, err
	}
	if err = advance(ctx, tx, t, j); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
