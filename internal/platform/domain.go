package platform

import (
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

type Command = command.Record

const (
	CommandStatusCreated   = contracts.CommandStatusCreated
	CommandStatusPublished = contracts.CommandStatusPublished
	CommandStatusSent      = contracts.CommandStatusSent
	CommandStatusAcked     = contracts.CommandStatusAcked
	CommandStatusFailed    = contracts.CommandStatusFailed
	CommandStatusTimeout   = contracts.CommandStatusTimeout
	CommandStatusExpired   = contracts.CommandStatusExpired
)
