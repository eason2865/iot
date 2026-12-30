package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestReserveSlotMeasuresOnlyBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slots := make(chan struct{}, 1)
		if wait, err := reserveSlot(t.Context(), slots, time.Now().Add(-time.Second)); err != nil || wait != 0 {
			t.Fatalf("free slot, late scheduler: wait=%v err=%v", wait, err)
		}
		for _, tc := range []struct{ release, want time.Duration }{
			{5 * time.Millisecond, 0},
			{15 * time.Millisecond, 5 * time.Millisecond},
		} {
			time.AfterFunc(tc.release, func() { <-slots })
			wait, err := reserveSlot(t.Context(), slots, time.Now().Add(10*time.Millisecond))
			if err != nil || wait != tc.want {
				t.Fatalf("release=%v wait=%v want=%v err=%v", tc.release, wait, tc.want, err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := reserveSlot(ctx, slots, time.Now()); err != context.Canceled {
			t.Fatalf("blocked sender: %v", err)
		}
	})
}

func TestReadCoverageSpansConnections(t *testing.T) {
	var f fleet
	f.recordRead(&meter{path: "/tenants/a/devices/1"})
	f.recordRead(&meter{path: "/tenants/a/devices/1"})
	f.recordRead(&meter{path: "/tenants/b/devices/1"})
	if n := f.uniqueReads.Load(); n != 2 {
		t.Fatalf("distinct devices across reconnects = %d", n)
	}
}

func TestScheduleHistogramEdges(t *testing.T) {
	var offers []offer
	for _, ms := range []int{0, 1, 2, 3, 5, 10, 50, 51} {
		offers = append(offers, offer{lag: time.Duration(ms) * time.Millisecond})
	}
	if got := scheduleHistogram(offers); got != [6]int{2, 1, 2, 1, 1, 1} {
		t.Fatal(got)
	}
}
