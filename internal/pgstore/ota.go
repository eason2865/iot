package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/ota/domain"
	otapg "iot/internal/ota/postgres"
)

var errNotificationBusy = errors.New("OTA notification command is locked")

// The device is already locked. Lock the rollout before the command, as
// cancellation and expiry do. Never wait on a command under the rollout lock.
func lockNotificationCommand(ctx context.Context, tx *sql.Tx, event command.Record) (*time.Time, error) {
	deadline, err := otapg.LockNotification(ctx, tx, event.TenantID, event.DeviceID, event.ID)
	if errors.Is(err, otapg.ErrNotificationIneligible) {
		return nil, contracts.ErrNotFound
	}
	if err != nil || deadline == nil {
		return nil, err
	}
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM commands WHERE id=$1 FOR UPDATE SKIP LOCKED)`, event.ID).Scan(&locked); err != nil {
		return nil, err
	}
	if !locked {
		return nil, errNotificationBusy
	}
	return deadline, nil
}

func (s *PostgresStore) OTA() *otapg.Store { return otapg.New(s.db) }

func (s *PostgresStore) NotifyOTA(ctx context.Context, n domain.Notification) error {
	tenant, device, job := n.Tenant, n.Device, n.Job
	payload, err := json.Marshal(map[string]string{"action": "ota.check", "jobId": job})
	if err != nil {
		return err
	}
	_, err = s.createCommand(ctx, tenant, device, "", payload, nil, func(ctx context.Context, tx *sql.Tx, id string) error { return otapg.Bind(ctx, tx, n, id) })
	if errors.Is(err, otapg.ErrNotificationBound) {
		return nil
	}
	if err != nil && ctx.Err() == nil && s.metrics != nil {
		s.metrics.IncOTANotificationFailure()
	}
	return err
}
