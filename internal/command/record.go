package command

import (
	"encoding/json"
	"time"

	"iot/internal/contracts"
)

func (c Record) Notice() Notice {
	return Notice{ID: c.ID, TenantID: c.TenantID, DeviceID: c.DeviceID, DispatchAttempts: c.DispatchAttempts}
}

func (c Record) TimeoutReason() string {
	return TimeoutReason(c.Status, c.DeadlineAt)
}

type Record struct {
	TraceParent      string                   `json:"-"` // Durable server context, excluded from wire formats.
	DeliveryAttempt  int                      `json:"-"` // Local token for the worker that admitted the MQTT publish.
	PublishUntil     time.Time                `json:"-"` // Local monotonic deadline derived from the database dispatch window.
	DeliveryUntil    time.Time                `json:"-"` // The worker must start publishing before this lease expires.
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
