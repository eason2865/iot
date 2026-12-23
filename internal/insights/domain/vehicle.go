package domain

import "time"

// VehicleSample combines partial messages with the same event timestamp. A later
// received value of the same metric wins; absent fields never erase a reading.
type VehicleSample struct {
	At                         time.Time
	Speed, Odometer, SOC, Fuel *float64
}
