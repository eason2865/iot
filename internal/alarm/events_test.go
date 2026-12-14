package alarm

import (
	"testing"
	"time"
)

func TestThresholdBoundaries(t *testing.T) {
	since := time.Unix(100, 0)
	for _, direction := range []string{"above", "below"} {
		r := Rule{Threshold: 10, Direction: direction, DurationSec: 60}
		if r.breached(10) || r.breached(9) != (direction == "below") || r.breached(11) != (direction == "above") {
			t.Errorf("incorrect threshold for %s", direction)
		}
		if r.sustained(since, since.Add(time.Minute-time.Nanosecond)) || !r.sustained(since, since.Add(time.Minute)) {
			t.Error("incorrect duration boundary")
		}
	}
}
