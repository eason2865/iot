package contracts

// ShadowSettings uses an absent interval for a device with no configuration yet.
type ShadowSettings struct {
	ReportIntervalSeconds *int64 `json:"reportIntervalSeconds,omitempty"`
}

func (s ShadowSettings) Valid() bool {
	return s.ReportIntervalSeconds != nil && *s.ReportIntervalSeconds >= 1 && *s.ReportIntervalSeconds <= 3600
}

type DeviceShadow struct {
	Version         int64          `json:"version"`
	Desired         ShadowSettings `json:"desired"`
	ReportedVersion int64          `json:"reportedVersion"`
	Reported        ShadowSettings `json:"reported"`
	InSync          bool           `json:"inSync"`
}
