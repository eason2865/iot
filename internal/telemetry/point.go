package telemetry

import "time"

type Point struct {
	At    time.Time `json:"at"`
	Value float64   `json:"value"`
	Count int       `json:"samples"`
}

// HistoryWidth aligns numeric series with the requested start and returns
// at most 240 half-open buckets. Empty buckets have no point.
func HistoryWidth(from, to time.Time) time.Duration {
	return max(time.Minute, ((to.Sub(from)-1)/(240*time.Millisecond)+1)*time.Millisecond)
}
