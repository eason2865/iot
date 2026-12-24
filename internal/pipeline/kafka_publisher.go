package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	commandtrace "iot/internal/command/observe"
	"iot/internal/instrument"
	"iot/internal/kafkaclient"
	"iot/internal/telemetry"
)

type KafkaPublisher struct {
	config          KafkaPublisherConfig
	ready           atomic.Bool
	telemetryWriter *kafka.Writer
	commandWriter   *kafka.Writer
	metrics         *instrument.Metrics
}

type KafkaPublisherConfig struct {
	Brokers        []string
	TelemetryTopic string
	CommandTopic   string
	TopicConfig    KafkaTopicConfig
}

func NewKafkaPublisher(cfg KafkaPublisherConfig, metrics *instrument.Metrics) (*KafkaPublisher, error) {
	p, err := NewPendingKafkaPublisher(cfg, metrics)
	if err != nil || p == nil {
		return p, err
	}
	timeout := cfg.TopicConfig.SetupTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err = p.Prepare(ctx); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

// NewPendingKafkaPublisher allocates writers without contacting the broker.
// Prepare verifies topic durability before either writer can publish.
func NewPendingKafkaPublisher(cfg KafkaPublisherConfig, metrics *instrument.Metrics) (*KafkaPublisher, error) {
	if len(cfg.Brokers) == 0 {
		return nil, nil
	}
	telemetryTopic := cfg.TelemetryTopic
	if telemetryTopic == "" {
		telemetryTopic = "iot.telemetry"
	}
	commandTopic := cfg.CommandTopic
	if commandTopic == "" {
		commandTopic = "iot.command"
	}
	if c := cfg.TopicConfig.normalized(); c.MinInsyncReplicas > c.ReplicationFactor {
		return nil, errors.New("min.insync.replicas exceeds replication factor")
	}
	// Combine concurrent samples for the same partition without delaying commands.
	telemetryWriter := NewBusinessKafkaWriter(cfg.Brokers, telemetryTopic)
	telemetryWriter.BatchSize = 32
	telemetryWriter.BatchTimeout = 2 * time.Millisecond
	return &KafkaPublisher{
		config:          cfg,
		telemetryWriter: telemetryWriter,
		commandWriter:   NewBusinessKafkaWriter(cfg.Brokers, commandTopic),
		metrics:         metrics,
	}, nil
}

func (p *KafkaPublisher) Prepare(ctx context.Context) error {
	if err := ensureKafkaTopicsUntil(ctx, p.config.Brokers, businessTopicConfig(p.config.TopicConfig), p.telemetryWriter.Topic, p.commandWriter.Topic); err != nil {
		return err
	}
	p.ready.Store(true)
	return nil
}

func NewBusinessKafkaWriter(brokers []string, topic string) *kafka.Writer {
	// Acknowledge durable business events only after the in-sync replicas agree.
	return &kafka.Writer{
		Transport:              kafkaclient.Transport(),
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		BatchSize:              1,
		BatchTimeout:           10 * time.Millisecond,
		BatchBytes:             businessBatchBytes,
		AllowAutoTopicCreation: false,
	}
}

func (p *KafkaPublisher) Close() error {
	if p == nil {
		return nil
	}
	var errs []string
	if p.telemetryWriter != nil {
		if err := p.telemetryWriter.Close(); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if p.commandWriter != nil {
		if err := p.commandWriter.Close(); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

func (p *KafkaPublisher) PublishTelemetry(ctx context.Context, record telemetry.Record) error {
	if p == nil || p.telemetryWriter == nil {
		return nil
	}
	if !p.ready.Load() {
		return errors.New("Kafka topics are not ready")
	}
	value, err := json.Marshal(record)
	if err != nil {
		p.metrics.IncKafkaPublish("telemetry", "error")
		return err
	}
	defer p.metrics.ObserveStage("telemetry_publish", time.Now())
	err = writeKafkaMessageWithRetry(ctx, p.telemetryWriter, kafka.Message{
		Key:   []byte(record.DeviceID),
		Value: value,
	})
	if err != nil {
		p.metrics.IncKafkaPublish("telemetry", "error")
		return err
	}
	p.metrics.IncKafkaPublish("telemetry", "ok")
	return nil
}

func (p *KafkaPublisher) PublishCommand(ctx context.Context, cmd command.Record) (retErr error) {
	if p == nil || p.commandWriter == nil {
		return nil
	}
	if !p.ready.Load() {
		return errors.New("Kafka topics are not ready")
	}
	ctx, span := commandtrace.Start(ctx, "command.kafka.publish", cmd.ID, trace.SpanKindProducer)
	defer func() { commandtrace.End(span, retErr) }()
	value, err := json.Marshal(cmd.Notice())
	if err != nil {
		p.metrics.IncKafkaPublish("command", "error")
		return err
	}
	msg := kafka.Message{Key: []byte(cmd.DeviceID), Value: value}
	if parent := commandtrace.Parent(ctx); parent != "" {
		msg.Headers = []kafka.Header{{Key: "traceparent", Value: []byte(parent)}}
	}
	defer p.metrics.ObserveStage("command_publish", time.Now())
	err = writeKafkaMessageWithRetry(ctx, p.commandWriter, msg)
	if err != nil {
		p.metrics.IncKafkaPublish("command", "error")
		return err
	}
	p.metrics.IncKafkaPublish("command", "ok")
	return nil
}

func writeKafkaMessageWithRetry(ctx context.Context, writer *kafka.Writer, msg kafka.Message) error {
	var err error
	for _, delay := range []time.Duration{
		0,
		200 * time.Millisecond,
		500 * time.Millisecond,
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
	} {
		if delay > 0 {
			// The backoff wait is interruptible: without this a shutdown could
			// be stalled by the full ~32s retry schedule.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = writer.WriteMessages(attemptCtx, msg)
		cancel()
		if err == nil {
			return nil
		}
		if !isRetriableKafkaError(err) {
			return err
		}
	}
	return err
}

func isRetriableKafkaError(err error) bool {
	var kafkaErr kafka.Error
	if errors.As(err, &kafkaErr) && kafkaErr.Temporary() {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Temporary() {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection refused")
}
