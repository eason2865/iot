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
		if err := waitForOffer(t.Context(), timer, at, tailOffer(15-i, 15, end.Sub(at))); err != nil {
			t.Fatal(err)
		}
		if time.Now().Before(at) {
			t.Fatalf("offer %d released early", i)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, d := range []time.Duration{time.Hour, time.Millisecond, -time.Second} {
		if !errors.Is(waitForOffer(ctx, timer, end.Add(d), true), context.Canceled) {
			t.Fatal("ignored cancellation")
		}
	}
}

func TestTailOfferAtMixedRates(t *testing.T) {
	for rate, want := range map[int]int{20: 1, 167: 1, 2500: 5} {
		count := rate * 30
		tail := 0
		for i := range count {
			left := 30*time.Second - time.Duration(i)*time.Second/time.Duration(rate)
			if tailOffer(i, count, left) {
				tail++
			}
		}
		if tail != want || !tailOffer(count-1, count, time.Second/time.Duration(rate)) {
			t.Fatalf("rate=%d tail=%d want=%d", rate, tail, want)
		}
	}
}
