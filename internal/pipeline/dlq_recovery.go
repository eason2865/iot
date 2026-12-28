package pipeline

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// A quarantined receipt needs a targeted release after correcting the cause.
// Replaying its unchanged value cannot clear the durable rejection.
func (item DeadLetter) Quarantined() bool {
	return item.Stage == contracts.StageTelemetryTDengine && (item.Error == "invalid_field" || item.Error == "timestamp_range")
}

// ReplayMessage carries only identities obtained from the validated event.
// Keep the original envelope out of operator-facing diagnostics.
type ReplayMessage struct {
	kafka.Message
	TenantID, CommandID, MsgID string
}

// ReplayKafkaMessage uses the same device key as a live business event.
func ReplayKafkaMessage(item DeadLetter, value []byte, telemetryTopic string) (ReplayMessage, error) {
	var msg ReplayMessage
	msg.Topic = item.SourceTopic
	msg.Value = value
	var device string
	if item.Quarantined() {
		return msg, fmt.Errorf("quarantined TDengine receipt (%s): correct the cause and release the receipt for compensation", item.Error)
	}
	if command.NoticeConsumed(item.Stage) {
		return msg, fmt.Errorf("stage %s is diagnostic only: command notification consumed; recovery belongs to the dispatcher", item.Stage)
	}
	switch item.Stage {
	case contracts.StageMQTTKafka:
		env, err := contracts.DecodeEnvelope(value)
		if err != nil {
			return msg, err
		}
		tenant, id, suffix, ok := contracts.ParseDeviceTopic(item.SourceTopic)
		if !ok || suffix != contracts.TopicSuffixTelemetry || tenant != env.TenantID || id != env.DeviceID {
			return msg, fmt.Errorf("telemetry identity does not match source topic")
		}
		received, err := time.Parse(time.RFC3339Nano, item.ReceivedAt)
		if err != nil || received.IsZero() {
			return msg, fmt.Errorf("mqtt.kafka replay requires valid receivedAt")
		}
		if err := contracts.ValidateTelemetryTime(env.Ts, received); err != nil {
			return msg, err
		}
		msg.Topic = telemetryTopic
		msg.Value, err = json.Marshal(telemetry.Record{MsgID: env.MsgID, TenantID: tenant, DeviceID: id, Ts: env.Ts, Backfill: true, Type: env.Type, Version: env.Version, Payload: env.Payload, ReceivedAt: received})
		if err != nil {
			return msg, err
		}
		msg.TenantID, msg.MsgID = tenant, env.MsgID
		device = id
	case contracts.StageCommandDecode:
		cmd, err := command.DecodeNotice(value)
		if err != nil {
			return msg, err
		}
		msg.Value, err = json.Marshal(cmd)
		if err != nil {
			return msg, err
		}
		msg.TenantID, msg.CommandID = cmd.TenantID, cmd.ID
		device = cmd.DeviceID
	case contracts.StageTelemetryDecode, contracts.StageTelemetryPostgres, contracts.StageTelemetryTDengine:
		rec, err := telemetry.Decode(value)
		if err != nil {
			return msg, err
		}
		msg.TenantID, msg.MsgID = rec.TenantID, rec.MsgID
		device = rec.DeviceID
	default:
		return msg, fmt.Errorf("stage %s cannot be republished", item.Stage)
	}
	if msg.Topic == "" {
		return msg, fmt.Errorf("missing replay destination")
	}
	msg.Key = []byte(device)
	msg.Headers = []kafka.Header{{Key: "x-replayed-from-dlq", Value: []byte("true")}}
	return msg, nil
}
