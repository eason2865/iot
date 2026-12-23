package device

import "time"

type Profile struct {
	Revision     int64      `json:"revision"`
	DeviceID     string     `json:"deviceId"`
	ProductID    string     `json:"productId"`
	SiteID       string     `json:"siteId"`
	ModelVersion int        `json:"modelVersion"`
	Lifecycle    string     `json:"lifecycle"`
	Revoked      bool       `json:"revoked"`
	LastSeen     *time.Time `json:"lastSeenAt,omitempty"`
}
