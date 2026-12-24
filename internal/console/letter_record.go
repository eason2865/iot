package console

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/pipeline"
	pb "iot/proto/core/v1"
)

type letterRef struct {
	Cluster   string `json:"cluster"`
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	// A string on the wire preserves Kafka's 64-bit offset in JavaScript.
	Offset int64  `json:"offset,string"`
	Digest string `json:"digest"`
}

type letterView struct {
	Ref             letterRef `json:"ref"`
	Stage           string    `json:"stage"`
	At              time.Time `json:"at"`
	WrittenAt       time.Time `json:"writtenAt"`
	Source          string    `json:"source,omitempty"`
	SourcePartition int       `json:"sourcePartition"`
	SourceOffset    int64     `json:"sourceOffset,string"`
	Device          string    `json:"device,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	Impact          string    `json:"impact"`
	Replayable      bool      `json:"replayable"`
}

type recoveryRecord struct {
	letterView
	quarantineID string
	topic, key   string
	value        []byte
	ack          *pb.AckCommandRequest
}

func (b *letterBroker) describe(cluster string, msg kafka.Message, s alertScope, tenant string) (recoveryRecord, bool) {
	var item pipeline.DeadLetter
	if json.Unmarshal(msg.Value, &item) != nil || !slices.Contains(contracts.DeadLetterStages(), item.Stage) || s.Stage != "" && s.Stage != item.Stage {
		return recoveryRecord{}, false
	}
	service := "device-worker"
	if strings.HasPrefix(item.Stage, "mqtt.") {
		service = "telemetry-ingestor"
	}
	switch s.Rule {
	case "iot-tdengine-rejected", "iot-tdengine-backlog":
		if item.Stage != contracts.StageTelemetryTDengine || (s.Rule == "iot-tdengine-rejected" && !item.Quarantined()) {
			return recoveryRecord{}, false
		}
	case "iot-command-backlog":
		if !strings.HasPrefix(item.Stage, "command.") {
			return recoveryRecord{}, false
		}
	case "iot-offline-backlog", "iot-webhook-backlog", "iot-webhook-exhausted":
		return recoveryRecord{}, false
	}
	if !slices.Contains(s.services(), service) {
		return recoveryRecord{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, item.OccurredAt)
	// Kafka offset lookup and the alert on successful DLQ writes both
	// use the record timestamp. Keep the original failure time for diagnosis.
	if err != nil || msg.Time.Before(s.start()) || msg.Time.After(s.At) {
		return recoveryRecord{}, false
	}
	hash := sha256.Sum256(msg.Value)
	rec := recoveryRecord{letterView: letterView{
		Ref:   letterRef{Cluster: cluster, Topic: b.topic, Partition: msg.Partition, Offset: msg.Offset, Digest: hex.EncodeToString(hash[:])},
		Stage: item.Stage, Reason: diagnosticReason(item.Error), At: at, WrittenAt: msg.Time,
		Impact: s.text("需在来源处修正消息。", "Correct the message at its source."), SourcePartition: item.SourcePartition, SourceOffset: item.SourceOffset,
	}}
	value, err := base64.StdEncoding.DecodeString(item.ValueBase64)
	if err != nil {
		return recoveryRecord{}, false
	}
	var env contracts.Envelope
	envErr := json.Unmarshal(value, &env)
	owner, device, suffix, mqtt := contracts.ParseDeviceTopic(item.SourceTopic)
	if mqtt {
		if owner != tenant {
			return recoveryRecord{}, false
		}
		rec.Device = device
		rec.Source = item.SourceTopic
		switch item.Stage {
		case contracts.StageMQTTKafka:
			if message, err := pipeline.ReplayKafkaMessage(item, value, b.telemetry); err == nil {
				rec.topic, rec.key, rec.value = message.Topic, string(message.Key), message.Value
			}
		case contracts.StageCommandAck:
			ack, result, err := pipeline.DecodeCommandAck(item.SourceTopic, value)
			if err == nil {
				rec.ack = &pb.AckCommandRequest{Id: ack.CommandID, TenantId: owner, DeviceId: device, Result: &pb.CommandResult{Status: string(result.Status), ErrorCode: result.ErrorCode, Payload: result.Payload}}
			}
		case contracts.StageMQTTDecode, contracts.StageMQTTIdentity:
			if suffix != contracts.TopicSuffixTelemetry {
				return recoveryRecord{}, false
			}
		default:
			return recoveryRecord{}, false
		}
	} else {
		if item.SourceTopic != b.telemetry && item.SourceTopic != b.commands {
			return recoveryRecord{}, false
		}
		rec.Source = item.SourceTopic
		// Unattributable malformed Kafka records expose only platform coordinates to
		// platform-alert operators. No payload, source key or free-form error is exposed.
		if envErr != nil || !contracts.IsValidTenantID(env.TenantID) {
			rec.Impact = s.text("无法识别租户，仅显示平台元数据。", "Unknown tenant. Only platform metadata is visible.")
			return rec, true
		}
		if env.TenantID != tenant || !contracts.IsValidTopicPart(env.DeviceID) {
			return recoveryRecord{}, false
		}
		rec.Device = env.DeviceID
		telemetry := item.SourceTopic == b.telemetry && strings.HasPrefix(item.Stage, "telemetry.")
		isCommand := item.SourceTopic == b.commands && strings.HasPrefix(item.Stage, "command.") && item.Stage != contracts.StageCommandAck
		if item.Key == env.DeviceID && (telemetry || isCommand) {
			if message, err := pipeline.ReplayKafkaMessage(item, value, b.telemetry); err == nil {
				rec.topic, rec.key, rec.value = message.Topic, string(message.Key), message.Value
			}
		}
	}
	switch {
	case item.Quarantined():
		rec.quarantineID = item.QuarantineID(env)
		rec.Reason = item.Error
		rec.Impact = s.text("时序写入已隔离。修复原因后解除该收件记录的隔离，由 Worker 补写。", "Time-series write quarantined. Fix the cause and release the receipt for worker recovery.")
	case command.NoticeConsumed(item.Stage):
		rec.Impact = s.text("仅供诊断。该通知已领取，命令调度器会按有效期和重试规则处理。", "For diagnosis only. The dispatcher handles expiry and retries for this claimed command.")
	case rec.ack != nil:
		rec.Impact = s.text("按原设备回执更新命令结果。", "Update the command result from the original device acknowledgement.")
	case rec.topic == b.commands:
		rec.Impact = s.text("重新投递命令通知，Worker 核对持久化状态后可能向设备下发。", "Requeue the command notice. The worker may deliver it after checking stored state.")
	case rec.topic == b.telemetry:
		rec.Impact = s.text("将这条遥测重新投递至 "+b.telemetry+"，由 Worker 处理。", "Resubmit telemetry to "+b.telemetry+" for worker processing.")
	}
	rec.Replayable = rec.ack != nil || rec.topic != ""
	return rec, true
}

// Report only fixed diagnostic categories. Upstream errors may include raw messages.
func diagnosticReason(message string) string {
	for _, v := range []string{"unexpected end of JSON input", "invalid character", "context deadline exceeded", "connection refused", "connection reset", "timed out", "identity mismatch", "receivedAt is required", "partition count", "replication factor", "min.insync.replicas", "Invalid Replication Factor"} {
		if strings.Contains(message, v) {
			return v
		}
	}
	return ""
}
