package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"iot/internal/ota"
)

var errNotificationBusy = errors.New("OTA notification command is locked")

// The device is already locked. Lock the rollout before the command, as
// cancellation and expiry do. Never wait on a command under the rollout lock.
func lockNotificationCommand(ctx context.Context, tx *sql.Tx, event Command) (*time.Time, error) {
	deadline, err := ota.LockNotification(ctx, tx, event.TenantID, event.DeviceID, event.ID)
	if errors.Is(err, ota.ErrNotificationIneligible) {
		return nil, ErrNotFound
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

func (s *PostgresStore) OTAService(keys string) (*ota.Service, error) {
	return ota.New(s.db, keys, s.AuthenticateDeviceContext, s.notifyOTA)
}

func (s *PostgresStore) notifyOTA(ctx context.Context, n ota.Notification) error {
	tenant, device, job := n.Tenant, n.Device, n.Job
	payload, err := json.Marshal(map[string]string{"action": "ota.check", "jobId": job})
	if err != nil {
		return err
	}
	_, err = s.createCommand(ctx, tenant, device, "", payload, nil, n.Bind)
	if errors.Is(err, ota.ErrNotificationBound) {
		return nil
	}
	if err != nil && ctx.Err() == nil && s.metrics != nil {
		s.metrics.otaNotificationFailures.Inc()
	}
	return err
}
