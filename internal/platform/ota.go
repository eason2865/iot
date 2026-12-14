package platform

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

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
	key := fmt.Sprintf("ota-%x", sha256.Sum256([]byte(job+"\n"+device)))
	_, err = s.createCommand(ctx, tenant, device, key, payload, nil, n.Lock)
	if err != nil && ctx.Err() == nil && s.metrics != nil {
		s.metrics.otaNotificationFailures.Inc()
	}
	return err
}
