package platform

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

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

func ReplayKafkaPayload(item DeadLetter, value []byte, telemetryTopic string) (string, []byte, error) {
	if item.Stage == StageMQTTDecode || item.Stage == StageMQTTIdentity {
		return "", nil, fmt.Errorf("invalid MQTT messages must be corrected at their source")
	}
	if item.Stage != StageMQTTKafka {
		switch item.Stage {
		case StageCommandDecode, StageCommandTopic, StageCommandEncode, StageCommandMQTT:
			if _, err := decodeCommandEvent(value); err != nil {
				return "", nil, err
			}
		case StageTelemetryDecode, StageTelemetryPostgres, StageTelemetryTDengine:
			if _, err := DecodeTelemetryRecord(value); err != nil {
				return "", nil, err
			}
		}
		return item.SourceTopic, value, nil
	}
	var env contracts.Envelope
	if err := json.Unmarshal(value, &env); err != nil {
		return "", nil, err
	}
	tenant, device, suffix, ok := contracts.ParseDeviceTopic(item.SourceTopic)
	if !ok || suffix != contracts.TopicSuffixTelemetry || tenant != env.TenantID || device != env.DeviceID {
		return "", nil, fmt.Errorf("telemetry identity does not match source topic")
	}
	received, err := time.Parse(time.RFC3339Nano, item.OccurredAt)
	if err != nil || received.IsZero() {
		return "", nil, fmt.Errorf("mqtt.kafka replay requires valid occurredAt")
	}
	payload, err := json.Marshal(TelemetryRecord{MsgID: env.MsgID, TenantID: env.TenantID, DeviceID: env.DeviceID, Ts: env.Ts, Backfill: env.Backfill, Type: env.Type, Version: env.Version, Payload: env.Payload, ReceivedAt: received})
	return telemetryTopic, payload, err
}
