package platform

import (
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/contracts"
)

type Tenant struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Device struct {
	TenantID  string    `json:"tenantId"`
	DeviceID  string    `json:"deviceId"`
	ProductID string    `json:"productId"`
	Secret    string    `json:"secret,omitempty"`
	CreatedAt time.Time `json:"createdAt"`
}

type DeviceStatus struct {
	TenantID   string    `json:"tenantId"`
	DeviceID   string    `json:"deviceId"`
	Online     bool      `json:"online"`
	LastSeenAt time.Time `json:"lastSeenAt"`
}

type TelemetryRecord struct {
	Backfill bool            `json:"backfill,omitempty"`
	MsgID    string          `json:"msgId"`
	TenantID string          `json:"tenantId"`
	DeviceID string          `json:"deviceId"`
	Ts       int64           `json:"ts"`
	Type     string          `json:"type"`
	Version  string          `json:"version"`
	Payload  json.RawMessage `json:"payload"`
	// TDengineWritten is an internal sink-completion marker used only for DLQ
	// replay compensation; it must not be exposed on the management API.
	TDengineWritten bool      `json:"-"`
	ReceivedAt      time.Time `json:"receivedAt"`
}

// DecodeTelemetryRecord reads a Kafka record with its original server receive time.
func DecodeTelemetryRecord(value []byte) (TelemetryRecord, error) {
	var record TelemetryRecord
	if err := json.Unmarshal(value, &record); err != nil {
		return TelemetryRecord{}, err
	}
	if err := record.validateRecoveryFields(); err != nil {
		return TelemetryRecord{}, err
	}
	if err := contracts.ValidateTelemetryPayload(record.Payload); err != nil {
		return TelemetryRecord{}, err
	}
	return record, nil
}

func (record TelemetryRecord) validateRecoveryFields() error {
	if record.ReceivedAt.IsZero() {
		return fmt.Errorf("%w: telemetry receivedAt is required", contracts.ErrInvalidEnvelope)
	}
	if record.Ts <= 0 {
		return fmt.Errorf("%w: telemetry ts is required", contracts.ErrInvalidEnvelope)
	}
	return contracts.ValidateTelemetryFields(contracts.Envelope{TenantID: record.TenantID, DeviceID: record.DeviceID, MsgID: record.MsgID, Type: record.Type, Version: record.Version})
}

type Command struct {
	traceParent      string                   // Durable server context, excluded from wire formats.
	deliveryAttempt  int                      // Local token for the worker that admitted the MQTT publish.
	deliveryUntil    time.Time                // The worker must start publishing before this lease expires.
	ID               string                   `json:"id"`
	TenantID         string                   `json:"tenantId"`
	DeviceID         string                   `json:"deviceId"`
	Status           contracts.CommandStatus  `json:"status"`
	Payload          json.RawMessage          `json:"payload"`
	CreatedAt        time.Time                `json:"createdAt"`
	ExpiresAt        time.Time                `json:"expiresAt"`
	UpdatedAt        time.Time                `json:"updatedAt"`
	DispatchAttempts int                      `json:"dispatchAttempts"`
	DeadlineAt       time.Time                `json:"deadlineAt,omitempty"`
	Result           *contracts.CommandResult `json:"result,omitempty"`
}

const (
	CommandStatusCreated   = contracts.CommandStatusCreated
	CommandStatusPublished = contracts.CommandStatusPublished
	CommandStatusSent      = contracts.CommandStatusSent
	CommandStatusAcked     = contracts.CommandStatusAcked
	CommandStatusFailed    = contracts.CommandStatusFailed
	CommandStatusTimeout   = contracts.CommandStatusTimeout
	CommandStatusExpired   = contracts.CommandStatusExpired
)
