package device

type Registration struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	SiteID    string `json:"siteId"`
	Secret    string `json:"secret"`
}
