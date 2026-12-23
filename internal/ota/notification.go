package ota

import (
	"context"
	"database/sql"
	"errors"
	"time"

	commandpg "iot/internal/command/postgres"
)

// DispatchAllowedSQL applies to a dispatch candidate named c. It is a
// scheduling filter only. LockNotification remains the final delivery fence.
const DispatchAllowedSQL = `NOT EXISTS (
	SELECT 1 FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
	WHERE t.notification_command_id=c.id
	  AND (r.status<>'running' OR t.status<>'ready' OR t.batch<>r.batch
	       OR t.deadline IS NULL OR t.deadline<=statement_timestamp())
)`

// A paused worker may already have committed the Kafka offset. Re-arm a
// still valid notice or request a fresh command if its own window elapsed.
// Never replace a command which might have reached the device.
func resumeNotifications(ctx context.Context, tx *sql.Tx, tenant, job string) error {
	rows, err := tx.QueryContext(ctx, `SELECT t.notification_command_id
		FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
		WHERE t.tenant=$1 AND t.job=$2 AND t.batch=r.batch AND t.status='ready'
		  AND t.deadline>clock_timestamp() AND t.notification_command_id IS NOT NULL
		ORDER BY t.device FOR UPDATE OF t`, tenant, job)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil || len(ids) == 0 {
		return err
	}
	replace, err := commandpg.ResumeNotices(ctx, tx, tenant, ids)
	if err != nil || len(replace) == 0 {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE ota_targets SET notification_command_id=NULL,notify_after=statement_timestamp()
		WHERE tenant=$1 AND job=$2 AND notification_command_id=ANY($3::text[])`, tenant, job, replace)
	return err
}

// Notification identifies one leased wake-up for the current target.
type Notification struct {
	Tenant, Job, Device string
	Lease               time.Time
}

var ErrNotificationBound = errors.New("OTA target already has a notification")

// Bind links a newly inserted command in the same transaction. Lock the
// rollout before the target and check both clocks after acquiring the locks.
func (n Notification) Bind(ctx context.Context, tx *sql.Tx, id string) error {
	var batch int
	if err := tx.QueryRowContext(ctx, `SELECT batch FROM ota_rollouts WHERE tenant=$1 AND id=$2 AND status='running' FOR SHARE`, n.Tenant, n.Job).Scan(&batch); err != nil {
		return err
	}
	var bound, valid bool
	err := tx.QueryRowContext(ctx, `WITH target AS MATERIALIZED (
 SELECT deadline,notify_after,notification_command_id FROM ota_targets
 WHERE tenant=$1 AND job=$2 AND device=$3 AND batch=$4 AND status='ready' FOR UPDATE
 ) SELECT notification_command_id IS NOT NULL,
 COALESCE(deadline>clock_timestamp() AND notify_after=$5 AND notify_after>clock_timestamp(),false) FROM target`,
		n.Tenant, n.Job, n.Device, batch, n.Lease).Scan(&bound, &valid)
	if err != nil {
		return err
	}
	if bound {
		return ErrNotificationBound
	}
	if !valid {
		return sql.ErrNoRows
	}
	_, err = tx.ExecContext(ctx, `UPDATE ota_targets SET notification_command_id=$4,notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3`, n.Tenant, n.Job, n.Device, id)
	return err
}

var ErrNotificationIneligible = errors.New("OTA target no longer eligible for notification")

// LockNotification returns nil for ordinary commands. A linked command may
// proceed only for the current ready batch. Lock the rollout before its
// target so concurrent controls cannot change eligibility before commit.
// The caller must enforce the returned cutoff at the actual lease update.
func LockNotification(ctx context.Context, tx *sql.Tx, tenant, device, commandID string) (*time.Time, error) {
	var eligible bool
	var deadline sql.NullTime
	err := tx.QueryRowContext(ctx, `WITH rollout AS MATERIALIZED (
 SELECT r.tenant,r.id,r.status,r.batch FROM ota_rollouts r
 JOIN ota_targets t ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE t.notification_command_id=$1 AND t.tenant=$2 AND t.device=$3
 FOR SHARE OF r
)
SELECT r.status='running' AND t.status='ready' AND t.batch=r.batch, t.deadline
 FROM rollout r JOIN ota_targets t ON (t.tenant,t.job)=(r.tenant,r.id)
 WHERE t.device=$3 FOR SHARE OF t`, commandID, tenant, device).Scan(&eligible, &deadline)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !eligible || !deadline.Valid {
		return nil, ErrNotificationIneligible
	}
	return &deadline.Time, nil
}

// Collect only the wake-ups linked to the targets changed by this statement.
func closeTargets(ctx context.Context, tx *sql.Tx, tenant, job, reason, update string) (bool, error) {
	rows, err := tx.QueryContext(ctx, update+" RETURNING notification_command_id", tenant, job)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var ids []string
	changed := false
	for rows.Next() {
		var id sql.NullString
		if err := rows.Scan(&id); err != nil {
			return false, err
		}
		changed = true
		if id.Valid {
			ids = append(ids, id.String)
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return changed, commandpg.RevokeIDs(ctx, tx, tenant, ids, reason)
}
