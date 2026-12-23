package domain

import "testing"

func TestProgressAfterReviewedFailure(t *testing.T) {
	p := Progress{Batch: 1, NextBatch: 2, FailureLimit: 1, Failed: 1, TotalFailed: 1, Active: 1}
	check := func(want Decision, changed bool) {
		t.Helper()
		if got, ok := p.Advance(); got != want || ok != changed {
			t.Fatalf("progress %+v: got %+v, %t want %+v, %t", p, got, ok, want, changed)
		}
	}
	check(Decision{"paused", 1, 0}, true)
	p.Acknowledged = 1
	check(Decision{"running", 1, 1}, false)
	p.Active, p.Failed, p.TotalFailed = 0, 2, 2
	check(Decision{"paused", 1, 1}, true)
	p.Acknowledged = 2
	check(Decision{"running", 2, 0}, true)
	p.Batch, p.NextBatch, p.Acknowledged, p.Failed = 2, 0, 0, 0
	check(Decision{"completed_with_failures", 2, 0}, true)
	p.TotalFailed = 0
	check(Decision{"completed", 2, 0}, true)
}

func TestControlDoesNotReopenTerminalRollouts(t *testing.T) {
	for _, state := range []string{"completed", "completed_with_failures", "cancelled"} {
		for _, action := range []string{"resume", "pause", "cancel"} {
			if got, ok := Control(state, action); ok || got != state {
				t.Fatalf("%s + %s -> %s", state, action, got)
			}
		}
	}
}
