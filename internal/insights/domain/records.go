package domain

import (
	"encoding/json"
	"time"
)

type Key struct{ Tenant, Device, Metric string }

// The settings and run snapshot are immutable JSON documents. Storage indexes
// their metadata without decoding provider-specific forecast data.
type Profile struct {
	Revision int32
	Settings json.RawMessage
}

type RunSummary struct {
	ID, Date  string
	CreatedAt time.Time
}

type Run struct {
	RunSummary
	Snapshot json.RawMessage
}

type VehicleAlarm struct {
	Metric, Direction string
	Threshold         float64
	Opened            time.Time
	Recovered, Closed *time.Time
}
