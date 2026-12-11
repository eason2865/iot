package console

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"iot/internal/contracts"
	"iot/internal/platform"
	pb "iot/proto/core/v1"
	"slices"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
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
	topic, key string
	value      []byte
	ack        *pb.AckCommandRequest
}

func (b *letterBroker) describe(cluster string, msg kafka.Message, s alertScope, tenant string) (recoveryRecord, bool) {
	var item platform.DeadLetter
	if json.Unmarshal(msg.Value, &item) != nil || !slices.Contains(platform.DeadLetterStages(), item.Stage) || s.Stage != "" && s.Stage != item.Stage {
		return recoveryRecord{}, false
	}
	service := "device-worker"
	if strings.HasPrefix(item.Stage, "mqtt.") {
		service = "telemetry-ingestor"
	}
	if !slices.Contains(s.services(), service) {
		return recoveryRecord{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, item.OccurredAt)
	if err != nil || at.Before(s.start()) || at.After(s.At) {
		return recoveryRecord{}, false
	}
	hash := sha256.Sum256(msg.Value)
	rec := recoveryRecord{letterView: letterView{Ref: letterRef{Cluster: cluster, Topic: b.topic, Partition: msg.Partition, Offset: msg.Offset, Digest: hex.EncodeToString(hash[:])}, Stage: item.Stage, Reason: diagnosticReason(item.Error), At: at, Impact: "需在来源处修正消息。", SourcePartition: item.SourcePartition, SourceOffset: item.SourceOffset}}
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
		case platform.StageMQTTKafka:
			if suffix == contracts.TopicSuffixTelemetry && envErr == nil && env.TenantID == owner && env.DeviceID == device && contracts.ValidateEnvelope(env) == nil {
				message, err := platform.ReplayKafkaMessage(item, value, b.telemetry)
				if err != nil {
					return recoveryRecord{}, false
				}
				rec.topic, rec.key, rec.value = message.Topic, string(message.Key), message.Value
			}
		case platform.StageCommandAck:
			ack, result, err := platform.DecodeReplayAck(item, value)
			if err == nil {
				rec.ack = &pb.AckCommandRequest{Id: ack.CommandID, TenantId: owner, DeviceId: device, Result: &pb.CommandResult{Status: string(result.Status), ErrorCode: result.ErrorCode, Payload: result.Payload}}
			}
		case platform.StageMQTTDecode, platform.StageMQTTIdentity:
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
			rec.Impact = "无法识别租户，仅显示平台元数据。"
			return rec, true
		}
		if env.TenantID != tenant || !contracts.IsValidTopicPart(env.DeviceID) {
			return recoveryRecord{}, false
		}
		rec.Device = env.DeviceID
		if item.Key == env.DeviceID {
			switch {
			case item.SourceTopic == b.telemetry && strings.HasPrefix(item.Stage, "telemetry."):
				if _, err := platform.DecodeTelemetryRecord(value); err == nil && contracts.ValidateEnvelope(env) == nil {
					rec.topic = b.telemetry
				}
			case item.SourceTopic == b.commands && strings.HasPrefix(item.Stage, "command.") && item.Stage != platform.StageCommandAck:
				var cmd platform.Command
				if json.Unmarshal(value, &cmd) == nil && contracts.ValidateCommandID(cmd.ID) == nil && cmd.DispatchAttempts >= 0 {
					rec.topic = b.commands
				}
			}
			rec.key = item.Key
			rec.value = value
		}
	}
	switch {
	case rec.ack != nil:
		rec.Impact = "按原设备回执更新命令结果。"
	case rec.topic == b.commands:
		rec.Impact = "重新投递命令通知，Worker 核对持久化状态后可能向设备下发。"
	case rec.topic == b.telemetry:
		rec.Impact = "将这条遥测重新投递至 " + b.telemetry + "，由 Worker 处理。"
	}
	rec.Replayable = rec.ack != nil || rec.topic != ""
	return rec, true
}

// Report only fixed diagnostic categories. Upstream errors may include raw messages.
func diagnosticReason(message string) string {
	for _, v := range []string{"unexpected end of JSON input", "invalid character", "context deadline exceeded", "connection refused", "connection reset", "timed out", "identity mismatch", "receivedAt is required"} {
		if strings.Contains(message, v) {
			return v
		}
	}
	return ""
}
