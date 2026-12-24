package domain

import (
	"testing"
	"time"
)

func TestWindowUsesSiteClockAndExcludesFutureObservations(t *testing.T) {
	now := time.Date(2026, 3, 9, 4, 0, 0, 0, time.UTC)
	w, err := Window("2026-03-08", "America/Los_Angeles", 60, now)
	if err != nil || !w.Known.Equal(w.Start) || w.End.Sub(w.Start) != 23*time.Hour {
		t.Fatal(w, err)
	}
	future, err := Window("2026-03-09", "America/Los_Angeles", 60, now)
	if err != nil || !future.Known.Equal(now) {
		t.Fatal(future, err)
	}
	if _, err := Window("2026-03-10", "America/Los_Angeles", 60, now); err == nil {
		t.Fatal("accepted date beyond site tomorrow")
	}
	if _, err := Window("2026-03-08", "America/Los_Angeles", 0, now); err == nil {
		t.Fatal("accepted zero interval")
	}
}
