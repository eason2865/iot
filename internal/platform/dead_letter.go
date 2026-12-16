package platform

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/kafkaclient"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
)

// Base64 adds one third to a roughly 1 MiB business record, before JSON
// metadata and Kafka framing. The DLQ must not reuse the business writer cap.
const deadLetterBatchBytes = 2 << 20

func deadLetterTopicConfig(cfg KafkaTopicConfig) KafkaTopicConfig {
	cfg.MinMessageBytes = max(cfg.MinMessageBytes, deadLetterBatchBytes)
	return cfg
}

func newDeadLetterWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{Transport: kafkaclient.Transport(), Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		BatchSize: 1, BatchBytes: deadLetterBatchBytes, AllowAutoTopicCreation: false}
}

type DeadLetter struct {
	EventID         string `json:"eventId,omitempty"`
	SourceTopic     string `json:"sourceTopic"`
	SourcePartition int    `json:"sourcePartition"`
	SourceOffset    int64  `json:"sourceOffset"`
	Key             string `json:"key,omitempty"`
	ValueBase64     string `json:"valueBase64"`
	Stage           string `json:"stage"`
	Error           string `json:"error"`
	OccurredAt      string `json:"occurredAt"`
	ReceivedAt      string `json:"receivedAt,omitempty"`
}

// QuarantineID identifies the rejected PostgreSQL receipt, independent of
// retries, Kafka offsets and the time a worker published the diagnostic.
func (item DeadLetter) QuarantineID(env contracts.Envelope) string {
	if !item.Quarantined() || env.TenantID == "" || env.DeviceID == "" || env.MsgID == "" {
		return ""
	}
	key, _ := json.Marshal([5]string{item.Stage, env.TenantID, env.DeviceID, env.MsgID, item.Error})
	return fmt.Sprintf("%x", sha256.Sum256(key))
}

func encodeDeadLetter(msg kafka.Message, stage string, cause error) ([]byte, error) {
	item := DeadLetter{SourceTopic: msg.Topic, SourcePartition: msg.Partition, SourceOffset: msg.Offset, Key: string(msg.Key), ValueBase64: base64.StdEncoding.EncodeToString(msg.Value), Stage: stage, Error: cause.Error(), OccurredAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if stage == contracts.StageMQTTKafka {
		if msg.Time.IsZero() {
			return nil, fmt.Errorf("missing MQTT receipt time")
		}
		item.ReceivedAt = msg.Time.UTC().Format(time.RFC3339Nano)
	}
	if item.Quarantined() {
		var env contracts.Envelope
		if json.Unmarshal(msg.Value, &env) == nil {
			item.EventID = item.QuarantineID(env)
		}
	}
	return json.Marshal(item)
}

// publishDeadLetter records the message in the dead-letter topic. Every outcome
// is counted in iot_dlq_publish_total: a failure here means the message was NOT
// dead-lettered, which is the state that turns a bad record into a stuck
// consumer or a crash loop, so it must be visible rather than only logged.
func publishDeadLetter(ctx context.Context, writer *kafka.Writer, msg kafka.Message, stage string, cause error, metrics *Metrics) error {
	if writer == nil {
		if metrics != nil {
			metrics.IncDLQPublish(stage, "error")
		}
		return fmt.Errorf("dead-letter writer is not configured")
	}
	payload, err := encodeDeadLetter(msg, stage, cause)
	if err != nil {
		if metrics != nil {
			metrics.IncDLQPublish(stage, "error")
		}
		return err
	}
	if err := writeKafkaMessageWithRetry(ctx, writer, kafka.Message{Key: []byte(msg.Topic), Value: payload}); err != nil {
		if metrics != nil {
			metrics.IncDLQPublish(stage, "error")
		}
		return err
	}
	if metrics != nil {
		metrics.IncDLQPublish(stage, "ok")
	}
	return nil
}

func commitAfterDeadLetter(ctx context.Context, writer *kafka.Writer, reader *kafka.Reader, msg kafka.Message, stage string, cause error, metrics *Metrics) error {
	if err := publishDeadLetter(ctx, writer, msg, stage, cause, metrics); err != nil {
		return err
	}
	return reader.CommitMessages(ctx, msg)
}
