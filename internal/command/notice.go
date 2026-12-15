package command

import (
	"encoding/json"
	"errors"

	"iot/internal/contracts"
)

// Notice wakes a worker. Only the admission transaction supplies the payload.
type Notice struct {
	ID               string `json:"id"`
	DispatchAttempts int    `json:"dispatchAttempts"`
	TenantID         string `json:"tenantId"`
	DeviceID         string `json:"deviceId"`
}

func DecodeNotice(raw []byte) (Notice, error) {
	var n Notice
	if err := json.Unmarshal(raw, &n); err != nil {
		return Notice{}, err
	}
	if n.DispatchAttempts <= 0 {
		return Notice{}, errors.New("command dispatchAttempts must be positive")
	}
	if err := contracts.ValidateCommandID(n.ID); err != nil {
		return Notice{}, err
	}
	if err := contracts.ValidateDeviceIdentity(n.TenantID, n.DeviceID); err != nil {
		return Notice{}, err
	}
	return n, nil
}
