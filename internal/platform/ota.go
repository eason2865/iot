package platform

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"iot/internal/ota"
)

func (s *PostgresStore) OTAService(keys string) (*ota.Service, error) {
	return ota.New(s.db, keys, s.AuthenticateDeviceContext, func(ctx context.Context, tenant, device, job string) error {
		payload, err := json.Marshal(map[string]string{"action": "ota.check", "jobId": job})
		if err != nil {
			return err
		}
		key := fmt.Sprintf("ota-%x", sha256.Sum256([]byte(job+"\n"+device)))
		_, err = s.CreateCommandWithKey(ctx, tenant, device, key, payload)
		if err != nil && ctx.Err() == nil && s.metrics != nil {
			s.metrics.otaNotificationFailures.Inc()
		}
		return err
	})
}
