package platform

import (
	"context"
	"encoding/json"
	"errors"

	"iot/internal/ota"
)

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
