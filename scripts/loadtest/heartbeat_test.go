package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestResourceGuardStopsWhenHeartbeatStalls(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sample.stats")
	if err := os.WriteFile(path, []byte("ok"), 0600); err != nil {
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
