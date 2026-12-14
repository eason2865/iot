package contracts

type CommandStatus string

const (
	CommandStatusCreated CommandStatus = "created"
	// CommandStatusPublished means the command was written to Kafka but the
	// MQTT downlink has not been confirmed by device-worker yet.
	CommandStatusPublished CommandStatus = "published"
	// CommandStatusSent means device-worker delivered the command over MQTT.
	CommandStatusSent    CommandStatus = "sent"
	CommandStatusAcked   CommandStatus = "acked"
	CommandStatusFailed  CommandStatus = "failed"
	CommandStatusTimeout CommandStatus = "timeout"
	CommandStatusExpired CommandStatus = "expired"
)
