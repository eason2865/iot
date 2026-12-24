package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPacerPreservesAbsoluteDeadlines(t *testing.T) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	end := time.Now().Add(6 * time.Millisecond)
	for i := 15; i > 0; i-- {
		at := end.Add(-time.Duration(i) * 400 * time.Microsecond)
		if err := waitForOffer(t.Context(), timer, at, end); err != nil {
			t.Fatal(err)
		}
		if time.Now().Before(at) {
			t.Fatalf("offer %d released early", i)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, d := range []time.Duration{time.Hour, time.Millisecond, -time.Second} {
		if !errors.Is(waitForOffer(ctx, timer, end.Add(d), end), context.Canceled) {
			t.Fatal("ignored cancellation")
		}
	}
}
