package telemetry

import "time"

type Point struct {
	At    time.Time `json:"at"`
	Value float64   `json:"value"`
	Count int       `json:"samples"`
}
