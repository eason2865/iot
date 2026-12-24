package telemetry

import "time"

// PendingLetter retains the original failure time and bytes across retries.
type PendingLetter struct {
	ID         int64
	LeaseUntil time.Time
	Stage      string
	Key, Body  []byte
}
