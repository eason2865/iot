package ota

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"time"
)

func (s *Service) Run(ctx context.Context) {
	timer := time.NewTicker(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := s.tick(ctx); err != nil && ctx.Err() == nil {
				log.Printf("OTA dispatch: %v", err)
			}
		}
	}
}
func (s *Service) tick(ctx context.Context) error {
	// Lock jobs before modifying their targets. Multiple Core replicas may sweep concurrently.
	for range 32 {
		found, err := s.expire(ctx)
		if err != nil {
			return err
		}
		if !found {
			break
		}
	}
	if s.notify == nil {
		return nil
	}
	rows, err := s.db.QueryContext(ctx, `WITH due AS (
 SELECT t.tenant,t.job,t.device FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE r.status='running' AND t.status='ready' AND t.notify_after<=now() AND t.deadline>now()
 ORDER BY t.notify_after LIMIT 32 FOR UPDATE OF t SKIP LOCKED)
 UPDATE ota_targets t SET notify_after=now()+interval '1 minute' FROM due WHERE (t.tenant,t.job,t.device)=(due.tenant,due.job,due.device) RETURNING t.tenant,t.job,t.device`)
	if err != nil {
		return err
	}
	var batch [][3]string
	for rows.Next() {
		var v [3]string
		if err = rows.Scan(&v[0], &v[1], &v[2]); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, v)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, v := range batch {
		if err = s.notify(ctx, v[0], v[2], v[1]); err != nil {
			continue
		}
		if _, err = s.db.ExecContext(ctx, `UPDATE ota_targets SET notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3`, v[0], v[1], v[2]); err != nil {
			return err
		}
	}
	return nil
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
	result, err := tx.ExecContext(ctx, `UPDATE ota_targets SET status='expired',detail='批次超时，未确认升级成功',notify_after=NULL WHERE tenant=$1 AND job=$2 AND status IN ('ready','downloading','installing') AND deadline<=now()`, t, j)
	if err != nil {
		return false, err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return false, err
	}
	if err = advance(ctx, tx, t, j); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
