package pipeline

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/kafkaclient"
)

func (w *Worker) configureKafka(cfg WorkerConfig) {
	if len(cfg.KafkaBrokers) == 0 {
		return
	}
	telemetryTopic := cmp.Or(cfg.TelemetryTopic, "iot.telemetry")
	commandTopic := cmp.Or(cfg.CommandTopic, "iot.command")
	dlqTopic := cmp.Or(cfg.DLQTopic, "iot.dlq")
	w.dlqWriter = newDeadLetterWriter(cfg.KafkaBrokers, dlqTopic)
	w.dlqReady = make(chan struct{})
	w.prepareConsumers = func(ctx context.Context) error {
		if err := ensureKafkaTopicsUntil(ctx, cfg.KafkaBrokers, deadLetterTopicConfig(cfg.DLQTopicConfig), dlqTopic); err != nil {
			return err
		}
		close(w.dlqReady)
		if err := ensureKafkaTopicsUntil(ctx, cfg.KafkaBrokers, businessTopicConfig(cfg.TopicConfig), telemetryTopic, commandTopic); err != nil {
			return err
		}
		groupID := cmp.Or(cfg.KafkaGroupID, "iot-device-worker")
		// Workers commit past tenants outside their scope. Different scopes
		// must never share offsets, even for the same topic.
		if len(w.tenantAllowlist) > 0 {
			groupID += "-" + tenantSetHash(cfg.TenantIDs)
		}
		base := kafka.ReaderConfig{
			Dialer: kafkaclient.Dialer(), Brokers: cfg.KafkaBrokers,
			StartOffset: cmp.Or(cfg.KafkaStartOffset, kafka.FirstOffset),
			MinBytes:    1, MaxBytes: 10e6, QueueCapacity: 8,
		}
		telemetry, command := base, base
		telemetry.Topic, telemetry.GroupID = telemetryTopic, groupID+"-telemetry"
		// The durable receipt deduplicates a replay of the unflushed tail.
		telemetry.CommitInterval = 50 * time.Millisecond
		telemetry.ErrorLogger = kafka.LoggerFunc(func(format string, args ...any) { log.Printf("telemetry Kafka reader: "+format, args...) })
		command.Topic, command.GroupID = commandTopic, groupID+"-command"
		command.MaxWait = time.Second
		w.telemetryReader = kafka.NewReader(telemetry)
		w.commandReader = kafka.NewReader(command)
		return nil
	}
}

func retryConsumerError(err error) bool {
	return isRetriableKafkaError(err) || errors.Is(err, kafka.RebalanceInProgress) ||
		errors.Is(err, kafka.IllegalGeneration) || errors.Is(err, kafka.UnknownMemberId) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

func sleepBeforeKafkaRetry(ctx context.Context) {
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
