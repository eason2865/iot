package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestGeneratorPressure(t *testing.T) {
	dir := t.TempDir()
	if got := generatorPressure(dir); got != "" {
		t.Fatalf("missing counters reported as %q", got)
	}
	for file, data := range map[string]string{
		"memory.swap.current": "0\n",
		"memory.stat":         "pgfault 92\npgmajfault 8\n",
		"cpu.pressure":        "some avg10=0.00 total=104\nfull avg10=0.00 total=1\n",
		"io.pressure":         "some avg10=0.00 total=bad\nfull avg10=0.00 total=9\n",
		"memory.pressure":     "some avg10=0.00 total=4294967296\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if got := generatorPressure(dir); got != " swap_bytes=0 pgmajfault=8 cpu_some_us=104 memory_some_us=4294967296" {
		t.Fatalf("unexpected pressure counters: %q", got)
	}
}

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
