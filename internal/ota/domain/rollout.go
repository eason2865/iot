// Package domain defines OTA rollout decisions independently of storage and RPCs.
package domain

// Control validates an operator action against the locked rollout state.
// The application checks the reviewed revision before applying the action.
func Control(state, action string) (string, bool) {
	switch {
	case action == "pause" && state == "running":
		return "paused", true
	case action == "resume" && state == "paused":
		return "running", true
	case action == "cancel" && (state == "running" || state == "paused"):
		return "cancelled", true
	default:
		return state, false
	}
}

type Progress struct {
	Batch, NextBatch           int // Batch numbers start at one. Zero means no queued batch.
	FailureLimit, Acknowledged int
	Failed, Active             int
	TotalFailed                int
}

type Decision struct {
	Status              string
	Batch, Acknowledged int
}

// Advance evaluates a running rollout. Failures already reviewed on resume
// count toward the final outcome but not toward the next automatic pause.
func (p Progress) Advance() (Decision, bool) {
	next := Decision{Status: "running", Batch: p.Batch, Acknowledged: p.Acknowledged}
	switch {
	case p.Failed-p.Acknowledged >= p.FailureLimit:
		next.Status = "paused"
	case p.Active > 0:
		return next, false
	case p.NextBatch > 0:
		next.Batch, next.Acknowledged = p.NextBatch, 0
	case p.TotalFailed > 0:
		next.Status = "completed_with_failures"
	default:
		next.Status = "completed"
	}
	return next, true
}
