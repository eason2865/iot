package command

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"iot/internal/contracts"
)

// Kafka carries a small notice. Bound the full MQTT downlink separately.
const MaxValueBytes = (1 << 20) - 1024

func ValidateInput(tenant, device string, payload json.RawMessage) error {
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if err := contracts.ValidateCommandPayload(payload); err != nil {
		return err
	}
	return CheckCapacity(tenant, device, payload)
}

func CheckCapacity(tenant, device string, payload json.RawMessage) error {
	// Reserve the longest status and timestamp precision after JSONB normalization.
	stamp := time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	value, err := json.Marshal(Downlink{ID: strings.Repeat("x", 36), TenantID: tenant, DeviceID: device, Payload: payload, Status: contracts.CommandStatusPublished, CreatedAt: stamp, UpdatedAt: stamp, ExpiresAt: stamp})
	if err != nil {
		return err
	}
	if len(value) > MaxValueBytes {
		return fmt.Errorf("%w: encoded command exceeds %d bytes", contracts.ErrInvalidPayload, MaxValueBytes)
	}
	return nil
}
