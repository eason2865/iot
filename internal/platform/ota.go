package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"iot/internal/ota"
)

var errNotificationBusy = errors.New("OTA notification command is locked")

// Lock the rollout before its notification, as cancellation and expiry do.
// Never wait for a command while holding up rollout controls. The admission
// statement reads the current target and deadline after both locks are held.
func lockNotificationCommand(ctx context.Context, tx *sql.Tx, event Command) error {
	var locked bool
	err := tx.QueryRowContext(ctx, `WITH rollout AS MATERIALIZED (
 SELECT t.notification_command_id FROM ota_targets t
 JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 WHERE t.notification_command_id=$1 AND t.tenant=$2 AND t.device=$3
 FOR SHARE OF r
)
SELECT EXISTS (SELECT 1 FROM commands c WHERE c.id=rollout.notification_command_id
 FOR UPDATE OF c SKIP LOCKED) FROM rollout`, event.ID, event.TenantID, event.DeviceID).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // Ordinary command.
	}
	if err != nil {
		return err
	}
	if !locked {
		return errNotificationBusy
	}
	return nil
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
