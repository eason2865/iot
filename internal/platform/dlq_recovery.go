package platform

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"iot/internal/contracts"
)

func DecodeReplayAck(item DeadLetter, value []byte) (CommandAckMessage, contracts.CommandResult, error) {
	var ack CommandAckMessage
	if err := contracts.DecodeRequestJSON(bytes.NewReader(value), &ack); err != nil {
		return ack, contracts.CommandResult{}, err
	}
	tenant, device, suffix, ok := contracts.ParseDeviceTopic(item.SourceTopic)
	if !ok || suffix != contracts.TopicSuffixAck || tenant != ack.TenantID || device != ack.DeviceID || contracts.ValidateCommandID(ack.CommandID) != nil {
		return ack, contracts.CommandResult{}, fmt.Errorf("ACK identity does not match source topic")
	}
	result, err := contracts.NormalizeCommandResult(contracts.CommandResult{Status: contracts.CommandStatus(ack.Status), ErrorCode: ack.ErrorCode, Payload: ack.Payload})
	if err != nil {
		return ack, contracts.CommandResult{}, err
	}
	return ack, result, nil
}

// ReplayKafkaMessage uses the same device key as a live business event.
func ReplayKafkaMessage(item DeadLetter, value []byte, telemetryTopic string) (kafka.Message, error) {
	var msg kafka.Message
	msg.Topic = item.SourceTopic
	msg.Value = value
	var device string
	switch item.Stage {
	case StageMQTTKafka:
		env, err := contracts.ParseEnvelope(value)
		if err != nil {
			return msg, err
		}
		tenant, id, suffix, ok := contracts.ParseDeviceTopic(item.SourceTopic)
		if !ok || suffix != contracts.TopicSuffixTelemetry || tenant != env.TenantID || id != env.DeviceID {
			return msg, fmt.Errorf("telemetry identity does not match source topic")
		}
		received, err := time.Parse(time.RFC3339Nano, item.OccurredAt)
		if err != nil || received.IsZero() {
			return msg, fmt.Errorf("mqtt.kafka replay requires valid occurredAt")
		}
		msg.Topic = telemetryTopic
		msg.Value, err = json.Marshal(TelemetryRecord{MsgID: env.MsgID, TenantID: tenant, DeviceID: id, Ts: env.Ts, Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload, ReceivedAt: received})
		if err != nil {
			return msg, err
		}
		device = id
	case StageCommandDecode, StageCommandTopic, StageCommandEncode, StageCommandMQTT:
		cmd, err := decodeCommandEvent(value)
		if err != nil {
			return msg, err
		}
		if err = contracts.ValidateDeviceIdentity(cmd.TenantID, cmd.DeviceID); err != nil {
			return msg, err
		}
		if err = contracts.ValidateCommandID(cmd.ID); err != nil {
			return msg, err
		}
		device = cmd.DeviceID
	case StageTelemetryDecode, StageTelemetryPostgres, StageTelemetryTDengine:
		rec, err := DecodeTelemetryRecord(value)
		if err != nil {
			return msg, err
		}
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
