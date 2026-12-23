package alarm

import "time"

func (r Rule) Breached(value float64) bool {
	return r.Direction == "above" && value > r.Threshold || r.Direction == "below" && value < r.Threshold
}

func (r Rule) Sustained(since, at time.Time) bool {
	return at.Sub(since) >= time.Duration(r.DurationSec)*time.Second
}
