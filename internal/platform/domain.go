package platform

import (
	"encoding/json"
	"time"

	"iot/internal/command"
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

func (c Command) notice() command.Notice {
	return command.Notice{ID: c.ID, TenantID: c.TenantID, DeviceID: c.DeviceID, DispatchAttempts: c.DispatchAttempts}
}

func (c Command) TimeoutReason() string {
	return command.TimeoutReason(c.Status, c.DeadlineAt)
}

type Command struct {
	traceParent      string                   // Durable server context, excluded from wire formats.
	deliveryAttempt  int                      // Local token for the worker that admitted the MQTT publish.
	publishUntil     time.Time                // Local monotonic deadline derived from the database dispatch window.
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
