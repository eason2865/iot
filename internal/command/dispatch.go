package command

import (
	"time"

	"iot/internal/contracts"
)

// MaxDispatchAttempts bounds Kafka notices per MQTT admission and the
// total number of MQTT admissions independently.
const MaxDispatchAttempts = 10

func RetryBackoff(attempt int) time.Duration {
	return time.Second * time.Duration(1<<min(max(attempt, 0), 6))
}

// These failures occur after admission. Only the dispatcher may issue a
// fresh notice. Republishing the consumed sequence cannot retry delivery.
func NoticeConsumed(stage string) bool {
	switch stage {
	case contracts.StageCommandTopic, contracts.StageCommandEncode, contracts.StageCommandMQTT:
		return true
	}
	return false
}
