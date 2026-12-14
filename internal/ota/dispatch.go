package ota

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"iot/internal/command"
)

const (
	notificationBatch       = 32
	notificationConcurrency = 4
)

const NotificationBacklogSQL = `SELECT 'ota_notify', count(*),
 greatest(0,extract(epoch from now()-min(t.deadline-make_interval(mins=>r.timeout_minutes))))
 FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE r.status='running' AND t.status='ready' AND t.notify_after IS NOT NULL AND t.deadline>now()`

func (s *Service) Run(ctx context.Context) {
	var loops sync.WaitGroup
	if s.notify != nil {
		loops.Go(func() { poll(ctx, "notifications", s.notifyBatch) })
	}
	poll(ctx, "expiration", s.expire)
	loops.Wait()
}

// Each operation claims a bounded unit of work. Drain known backlog immediately,
// but back off on database errors and when no more work is available.
func poll(ctx context.Context, name string, work func(context.Context) (bool, error)) {
	for ctx.Err() == nil {
		more, err := work(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("OTA %s: %v", name, err)
		} else if more {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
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
	return changed, command.RevokeIDs(ctx, tx, tenant, ids, reason)
}

func (s *Service) notifyBatch(ctx context.Context) (bool, error) {
	rows, err := s.db.QueryContext(ctx, `WITH due AS (
 SELECT t.tenant,t.job,t.device FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE r.status='running' AND t.status='ready' AND t.notify_after<=now() AND t.deadline>now()
 ORDER BY t.notify_after,t.deadline,t.tenant,t.job,t.device LIMIT $1 FOR UPDATE OF t SKIP LOCKED)
 UPDATE ota_targets t SET notify_after=now()+interval '1 minute' FROM due
 WHERE (t.tenant,t.job,t.device)=(due.tenant,due.job,due.device)
 RETURNING t.tenant,t.job,t.device,t.notify_after`, notificationBatch)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var batch []Notification
	for rows.Next() {
		var n Notification
		if err := rows.Scan(&n.Tenant, &n.Job, &n.Device, &n.Lease); err != nil {
			return false, err
		}
		batch = append(batch, n)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	var group errgroup.Group
	group.SetLimit(notificationConcurrency)
	for _, n := range batch {
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var retry any
			if err := s.notify(ctx, n); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Printf("OTA notification failed tenant=%q job=%q device=%q: %v", n.Tenant, n.Job, n.Device, err)
				retry = "10 seconds"
			}
			_, err := s.db.ExecContext(ctx, `UPDATE ota_targets SET notify_after=now()+$5::interval
 WHERE tenant=$1 AND job=$2 AND device=$3 AND status='ready' AND notify_after=$4`, n.Tenant, n.Job, n.Device, n.Lease, retry)
			return err
		})
	}
	return len(batch) == notificationBatch, group.Wait()
}

func (s *Service) expire(ctx context.Context) (bool, error) {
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
