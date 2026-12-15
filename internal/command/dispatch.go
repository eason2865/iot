package command

import (
	"time"

	"iot/internal/contracts"
)

func RetryBackoff(attempt int) time.Duration {
	return time.Second * time.Duration(1<<min(max(attempt, 0), 6))
}

// A publisher owns its attempt until completion or lease expiry.
// next_dispatch_at only schedules retries after a known failure.
const dispatchIdleSQL = `(dispatch_lease_until IS NULL OR dispatch_lease_until<=statement_timestamp())`

// Claiming the final attempt consumes its budget immediately, but must not
// let a later command overtake it before publication or lease expiry.
const dispatchQueueSQL = `c.status='created' AND c.expires_at>statement_timestamp()
  AND c.delivery_attempt<$3 AND c.delivery_lease_until IS NULL
  AND NOT c.delivery_revoked`

const dispatchBudgetSQL = `c.dispatch_attempts-c.delivery_dispatch<$3`
const DispatchCandidateSQL = dispatchQueueSQL + ` AND ` + dispatchBudgetSQL + ` AND c.next_dispatch_at<=statement_timestamp() AND ` + dispatchIdleSQL
const DispatchBlockerSQL = dispatchQueueSQL + ` AND (` + dispatchBudgetSQL + ` OR NOT ` + dispatchIdleSQL + `)`

// AdmissionSQL consumes any positive notification issued after the last
// delivery. The update fences all earlier notifications in the same row lock.
const AdmissionSQL = `$4>delivery_dispatch AND $4<=dispatch_attempts
 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND delivery_attempt < $6`

// These failures occur after admission. Only the dispatcher may issue a
// fresh notice. Republishing the consumed sequence cannot retry delivery.
func NoticeConsumed(stage string) bool {
	switch stage {
	case contracts.StageCommandTopic, contracts.StageCommandEncode, contracts.StageCommandMQTT:
		return true
	}
	return false
}
