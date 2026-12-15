package platform

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"iot/internal/contracts"
)

// Kafka carries a small notice. Bound the full MQTT downlink separately.
const businessBatchBytes = 1 << 20
const maxCommandValueBytes = (1 << 20) - 1024

func validateCommandInput(tenant, device string, payload json.RawMessage) error {
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if err := contracts.ValidateCommandPayload(payload); err != nil {
		return err
	}
	return checkCommandCapacity(tenant, device, payload)
}

func checkCommandCapacity(tenant, device string, payload json.RawMessage) error {
	// Reserve the longest status and timestamp precision after JSONB normalization.
	stamp := time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	value, err := json.Marshal(CommandDownlink{ID: strings.Repeat("x", 36), TenantID: tenant, DeviceID: device, Payload: payload, Status: CommandStatusPublished, CreatedAt: stamp, UpdatedAt: stamp, ExpiresAt: stamp})
	if err != nil {
		return err
	}
	if len(value) > maxCommandValueBytes {
		return fmt.Errorf("%w: encoded command exceeds %d bytes", contracts.ErrInvalidPayload, maxCommandValueBytes)
	}
	return nil
}

func businessTopicConfig(cfg KafkaTopicConfig) KafkaTopicConfig {
	cfg.MinMessageBytes = max(cfg.MinMessageBytes, businessBatchBytes)
	return cfg
}
