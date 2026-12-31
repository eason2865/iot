package pipeline

import (
	"context"
	"errors"
	"log"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"

	"iot/internal/command"
	"iot/internal/instrument"
	"iot/internal/telemetry"
)

type WorkerConfig struct {
	TelemetryConcurrency int
	ShadowStore          MQTTShadowStore
	KafkaBrokers         []string
	KafkaGroupID         string
	KafkaStartOffset     int64
	TelemetryTopic       string
	CommandTopic         string
	DLQTopic             string
	AckTopicFilter       string
	AckTopicFilters      []string
	TenantIDs            []string
	MQTTBrokerURL        string
	MQTTClientID         string
	MQTTUsername         string
	MQTTPassword         string
	// AckTimeout is how long a delivered command waits for the device ACK
	// before it is marked timeout. It starts only after the MQTT downlink
	// succeeds (MarkCommandSent).
	AckTimeout time.Duration
	// TopicConfig controls how the topics this worker consumes are created when
	// they are missing. The DLQ writer already used RequireAll, so the topic's
	// min.insync.replicas must match or a degraded ISR blocks dead-lettering.
	TopicConfig KafkaTopicConfig
	// DLQTopicConfig is applied to the dead-letter topic only, so a retention
	// policy can bound it without also truncating the telemetry topics.
	DLQTopicConfig KafkaTopicConfig
}

// WorkerStore persists received telemetry, command results and MQTT admission.
type WorkerStore interface {
	RestoreTelemetryContext(context.Context, telemetry.Record) (telemetry.Record, error)
	MarkTelemetryDeadLetterSent(context.Context, telemetry.Record) error
	command.ResultStore
	AdmitCommandDelivery(context.Context, command.Record, time.Duration) (command.Record, error)
	MarkCommandSentContext(context.Context, command.Record, time.Duration) error
}

type consumerReader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
	Config() kafka.ReaderConfig
	Close() error
}

type Worker struct {
	telemetryConcurrency int
	shadow               MQTTShadowStore
	shadowSlots          chan struct{}
	startupErr           error
	prepareConsumers     func(context.Context) error
	dlqReady             chan struct{}
	store                WorkerStore
	compensation         telemetryCompensationStore
	tdengine             telemetry.Sink
	mqtt                 mqtt.Client
	downlink             *commandDownlink
	telemetryReader      consumerReader
	commandReader        consumerReader
	dlqWriter            *kafka.Writer
	metrics              *instrument.Metrics
	tenantAllowlist      map[string]struct{}
	ackTimeout           time.Duration
	acks                 *workerAckState
	readiness            mqttReadiness
}

func NewWorker(cfg WorkerConfig, store WorkerStore, tdengine telemetry.Sink, metrics *instrument.Metrics) *Worker {
	ackTimeout := cfg.AckTimeout
	if ackTimeout <= 0 {
		ackTimeout = 5 * time.Minute
	}
	w := &Worker{
		store:                store,
		telemetryConcurrency: cfg.TelemetryConcurrency,
		shadow:               cfg.ShadowStore,
		shadowSlots:          make(chan struct{}, 32),
		tdengine:             tdengine,
		metrics:              metrics,
		tenantAllowlist:      tenantAllowlist(cfg.TenantIDs),
		ackTimeout:           ackTimeout,
		acks:                 newWorkerAckState(),
	}
	if tdengine != nil {
		var ok bool
		w.compensation, ok = store.(telemetryCompensationStore)
		if !ok {
			w.startupErr = errors.New("TDengine worker requires a store that can claim telemetry and mark writes complete")
			return w
		}
	}
	if err := w.configureMQTT(cfg); err != nil {
		w.startupErr = err
		w.acks.cancel()
		return w
	}
	w.configureKafka(cfg)
	return w
}

func (w *Worker) Run(ctx context.Context) error {
	if w != nil && w.startupErr != nil {
		return w.startupErr
	}
	if w == nil {
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer func() {
		w.readiness.stop()
		w.metrics.SetWorkerComponent("mqtt", false)
		cancel()
		w.stopAckHandling()
		if w.dlqWriter != nil {
			_ = w.dlqWriter.Close()
		}
	}()
	log.Printf("device-worker starting: kafka=%t mqtt=%t tenantAllowlist=%d", w.prepareConsumers != nil, w.mqtt != nil, len(w.tenantAllowlist))
	group, groupCtx := errgroup.WithContext(runCtx)
	if w.prepareConsumers != nil {
		w.metrics.SetWorkerComponent("kafka_telemetry", false)
		w.metrics.SetWorkerComponent("kafka_command", false)
	}
	if w.tdengine != nil {
		group.Go(func() error { w.compensateUnwrittenTelemetry(groupCtx); return nil })
	}
	// Only command admission depends on the MQTT subscription. Telemetry and
	// consumer lag monitoring can make progress while EMQX is unavailable.
	w.startDeviceControl(group, groupCtx)
	if w.prepareConsumers != nil {
		group.Go(func() error { return w.runConsumers(groupCtx) })
	}
	err := group.Wait()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (w *Worker) startDeviceControl(group *errgroup.Group, ctx context.Context) {
	group.Go(func() error { return w.connectMQTT(ctx) })
	if w.downlink != nil {
		group.Go(func() error { w.runDownlink(ctx); return nil })
	}
	group.Go(func() error {
		select {
		case <-ctx.Done():
			return nil
		case err := <-w.acks.fatal:
			return err
		}
	})
}
