package alarm

import (
	"testing"
	"time"
)

func TestThresholdBoundaries(t *testing.T) {
	since := time.Unix(100, 0)
	for _, direction := range []string{"above", "below"} {
		r := Rule{Threshold: 10, Direction: direction, DurationSec: 60}
		if r.Breached(10) || r.Breached(9) != (direction == "below") || r.Breached(11) != (direction == "above") {
			t.Errorf("incorrect threshold for %s", direction)
		}
		if r.Sustained(since, since.Add(time.Minute-time.Nanosecond)) || !r.Sustained(since, since.Add(time.Minute)) {
			t.Error("incorrect duration boundary")
		}
	}
}
