package main

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestFixedScheduleOverlapsVerification(t *testing.T) {
	t.Setenv("CAPACITY_TRACE", "")
	synctest.Test(t, func(t *testing.T) {
		base := time.Now()
		var starts [3]time.Duration
		var budget mixedBudget
		err := budget.run(t.Context(), 65*time.Second, true, func(ctx context.Context, start time.Time, offset, seconds int) windowResult {
			starts[offset/30] = time.Since(base)
			time.Sleep(time.Duration(seconds+4) * time.Second)
			return windowResult{end: offset + seconds}
		})
		if err != nil || starts != [3]time.Duration{0, 30 * time.Second, 60 * time.Second} || time.Since(base) != 69*time.Second {
			t.Fatalf("starts=%v elapsed=%v err=%v", starts, time.Since(base), err)
		}
	})
}

func TestSlowVerificationBoundsInFlightWindows(t *testing.T) {
	t.Setenv("CAPACITY_TRACE", "")
	synctest.Test(t, func(t *testing.T) {
		base := time.Now()
		var budget mixedBudget
		err := budget.run(t.Context(), 90*time.Second, true, func(ctx context.Context, start time.Time, offset, seconds int) windowResult {
			if offset >= 60 {
				t.Error("launched a third window")
			}
			<-ctx.Done()
			return windowResult{err: ctx.Err()}
		})
		if err == nil || errors.Is(err, context.Canceled) || time.Since(base) != 60*time.Second {
			t.Fatalf("elapsed=%v err=%v", time.Since(base), err)
		}
	})
}
