package main

import (
	"bytes"
	"context"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestGeneratorWakeupLagThreshold(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)
	scheduled := time.Unix(100, 0)
	logWakeupLag(logger, scheduled, scheduled.Add(time.Second))
	if output.Len() != 0 {
		t.Fatalf("logged a wakeup at the threshold: %s", output.String())
	}
	logWakeupLag(logger, scheduled, scheduled.Add(1250*time.Millisecond))
	if output.String() != "generator_wakeup_lag epoch_ms=101250 lag_ms=1250.00\n" {
		t.Fatalf("unexpected wakeup report: %s", output.String())
	}
}

func TestResourceGuardCountsOnlySuccessfulChecks(t *testing.T) {
	for sample, want := range map[string]uint64{
		"100 0 0 0 0": 0,
		"110 1 1 0 0": 1,
		"110 1 2 1 1": 1,
		"130 2 3 0 1": 2,
		"140 3":       0,
		"140 x 4 0 1": 0,
	} {
		if got := successfulChecks([]byte(sample)); got != want {
			t.Errorf("successfulChecks(%q) = %d, want %d", sample, got, want)
		}
	}
}

func TestResourceGuardStopsWhenHeartbeatStalls(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sample.stats")
	if err := os.WriteFile(path, []byte("110 1 1 0 0"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	stopped := false
	guardHeartbeat(ctx, path, 5*time.Millisecond, 40*time.Millisecond, func() { stopped = true })
	if !stopped {
		t.Fatal("stalled sampler did not stop load")
	}
}
