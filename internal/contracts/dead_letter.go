package contracts

// Dead-letter stages. These strings are operational identifiers: they appear in
// iot.dlq records, in the `-stage` filter of cmd/dlq-replay, and as the `stage`
// label of iot_dlq_publish_total. They are constants so the label cannot grow an
// accidental value through a typo in a call site.
const (
	StageMQTTDecode        = "mqtt.decode"
	StageMQTTIdentity      = "mqtt.identity"
	StageMQTTKafka         = "mqtt.kafka"
	StageTelemetryDecode   = "telemetry.decode"
	StageTelemetryPostgres = "telemetry.postgres"
	StageTelemetryTDengine = "telemetry.tdengine"
	StageCommandDecode     = "command.decode"
	StageCommandTopic      = "command.topic"
	StageCommandEncode     = "command.encode"
	StageCommandMQTT       = "command.mqtt"
	// StageCommandAck covers device ACK uplinks whose PostgreSQL transition
	// failed even after retries: without a dead-letter copy the ACK would be
	// silently lost and the command would wrongly expire as timeout.
	StageCommandAck = "command.ack"
)

// DeadLetterStages lists every stage that can appear in iot.dlq. cmd/dlq-replay
// and the metrics seeding use it so a new stage cannot be left unregistered.
func DeadLetterStages() []string {
	return []string{
		StageMQTTDecode,
		StageMQTTIdentity,
		StageMQTTKafka,
		StageTelemetryDecode,
		StageTelemetryPostgres,
		StageTelemetryTDengine,
		StageCommandDecode,
		StageCommandTopic,
		StageCommandEncode,
		StageCommandMQTT,
		StageCommandAck,
	}
}
