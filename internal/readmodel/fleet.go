package readmodel

import (
	"time"

	"iot/internal/alarm"
	"iot/internal/contracts"
)

type ArchiveEntry struct {
	Key, SHA256           string
	Samples, Bytes        int64
	First, Last, Verified time.Time
}

type TenantOverview struct {
	DeviceCount          int64     `json:"deviceCount"`
	CommandCount         int64     `json:"commandCount"`
	UnsuccessfulCommands int64     `json:"unsuccessfulCommands"`
	HourlyTelemetry      []int64   `json:"hourlyTelemetry"`
	WindowStart          time.Time `json:"windowStart"`
}

type ModelSummary struct {
	SupportsOTA  bool              `json:"supportsOta"`
	ID           string            `json:"id"`
	Label        string            `json:"label"`
	Version      int               `json:"version"`
	MetricLabels map[string]string `json:"metricLabels"`
}

type FleetAlarm struct {
	ID          int64      `json:"id,string"`
	DeviceID    string     `json:"deviceId"`
	Rule        alarm.Rule `json:"rule"`
	Opened      time.Time  `json:"openedAt"`
	Value       *float64   `json:"value,omitempty"`
	Confirmed   *time.Time `json:"confirmedAt,omitempty"`
	ConfirmedBy string     `json:"confirmedBy,omitempty"`
	Note        string     `json:"note,omitempty"`
	Recovered   *time.Time `json:"recoveredAt,omitempty"`
	Retired     *time.Time `json:"retiredAt,omitempty"`
}

func ValidFleetFilter(filter string) bool {
	return filter == "" || contracts.IsValidTopicPart(filter)
}
