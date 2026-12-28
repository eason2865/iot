package main

import (
	"testing"
	"time"
)

func TestScheduleHistogramEdges(t *testing.T) {
	var offers []offer
	for _, ms := range []int{0, 1, 2, 3, 5, 10, 50, 51} {
		offers = append(offers, offer{lag: time.Duration(ms) * time.Millisecond})
	}
	if got := scheduleHistogram(offers); got != [6]int{2, 1, 2, 1, 1, 1} {
		t.Fatal(got)
	}
}
