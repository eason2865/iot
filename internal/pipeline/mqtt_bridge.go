package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/instrument"
	"iot/internal/telemetry"
)

type MQTTBridgeConfig struct {
	BrokerURL          string
	ClientID           string
	Username           string
	Password           string
	TopicFilter        string
	PublishConcurrency int
	KafkaBrokers       []string
	DLQTopic           string
	DLQTopicConfig     KafkaTopicConfig
	// Production injects PostgreSQL as a durable inbox. Kafka failures are then
	// recoverable by the worker even if the ingestor is replaced during publishing.
	DeadLetters      DeadLetterOutbox
	AdmitTelemetry   func(context.Context, telemetry.Record) telemetry.Admission
	PreparePublisher func(context.Context) error
}

type MQTTBridge struct {
	prepareKafka   func(context.Context) error
	kafkaReady     chan struct{}
	client         mqtt.Client
	filter         string
	metrics        *instrument.Metrics
	publishSlots   chan struct{}
	publishStalled atomic.Bool
	dlqWriter      *kafka.Writer
	publisher      MessagePublisher
	deadLetters    DeadLetterOutbox
	admitTelemetry func(context.Context, telemetry.Record) telemetry.Admission
	ctx            context.Context
	cancel         context.CancelFunc
	mu             sync.Mutex
	stopping       bool
	pending        sync.WaitGroup
	errCh          chan error
	readiness      mqttReadiness
}

func NewMQTTBridge(cfg MQTTBridgeConfig, publisher MessagePublisher, metrics *instrument.Metrics) *MQTTBridge {
	if cfg.BrokerURL == "" || publisher == nil {
		return nil
	}
	filter := cfg.TopicFilter
	if filter == "" {
		filter = contracts.TelemetryTopicFilter
	}
	concurrency := cfg.PublishConcurrency
	if concurrency <= 0 {
		concurrency = 64
	}
	topic := cfg.DLQTopic
	if topic == "" {
		topic = "iot.dlq"
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &MQTTBridge{filter: filter, metrics: metrics, publishSlots: make(chan struct{}, concurrency), publisher: publisher, deadLetters: cfg.DeadLetters, admitTelemetry: cfg.AdmitTelemetry, ctx: ctx, cancel: cancel, errCh: make(chan error, 1)}
	if len(cfg.KafkaBrokers) > 0 {
		b.dlqWriter = newDeadLetterWriter(cfg.KafkaBrokers, topic)
	}
	if b.dlqWriter != nil || cfg.PreparePublisher != nil {
		b.kafkaReady = make(chan struct{})
		b.prepareKafka = func(ctx context.Context) error {
			if b.dlqWriter != nil {
				if err := ensureKafkaTopicsUntil(ctx, cfg.KafkaBrokers, deadLetterTopicConfig(cfg.DLQTopicConfig), topic); err != nil {
					return err
				}
			}
			if cfg.PreparePublisher != nil {
				if err := cfg.PreparePublisher(ctx); err != nil {
					return err
				}
			}
			close(b.kafkaReady)
			return nil
		}
	}
	opts := mqtt.NewClientOptions().AddBroker(cfg.BrokerURL).SetClientID(cfg.ClientID)
	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
	}
	if cfg.Password != "" {
		opts.SetPassword(cfg.Password)
	}
	opts.SetAutoReconnect(true).SetConnectRetry(true).SetConnectRetryInterval(2 * time.Second)
	// A callback must explicitly acknowledge only after durable handling.
	opts.SetAutoAckDisabled(true)
	// IsConnectionOpen fails readiness immediately on loss. Invalidate before
	// reconnecting; OnConnectionLost is asynchronous and may arrive too late.
	opts.OnReconnecting = func(mqtt.Client, *mqtt.ClientOptions) { b.readiness.reset() }
	opts.OnConnect = func(client mqtt.Client) {
		generation := b.readiness.reset()
		log.Printf("mqtt bridge connected: filter=%s", filter)
		// SubscribeMultiple keeps the wire filter as the SUBACK result key;
		// Paho Subscribe strips $share/<group>/ from that key.
		token := client.SubscribeMultiple(map[string]byte{filter: 1}, b.handleMessage)
		if !token.WaitTimeout(5 * time.Second) {
			b.fail(errors.New("mqtt bridge subscribe timeout"))
			return
		}
		if err := token.Error(); err != nil {
			b.fail(err)
			return
		}
		sub, ok := token.(*mqtt.SubscribeToken)
		if !ok {
			b.fail(fmt.Errorf("mqtt bridge subscription missing SUBACK: %s", filter))
			return
		}
		granted, present := sub.Result()[filter]
		if !present || granted != 1 {
			b.fail(fmt.Errorf("mqtt bridge subscription requires QoS 1: filter=%s SUBACK=%#x present=%t", filter, granted, present))
			return
		}
		b.readiness.confirm(generation)
	}
	b.client = mqtt.NewClient(opts)
	return b
}

// When all Kafka publishers are busy, use the MQTT callback for bounded
// backpressure. A committed inbox row can then go straight to compensation.
func (b *MQTTBridge) handleMessage(_ mqtt.Client, msg mqtt.Message) {
	b.mu.Lock()
	if b.stopping {
		b.mu.Unlock()
		return
	}
	b.pending.Add(1)
	b.mu.Unlock()
	if b.reservePublisher() {
		go func() {
			defer b.pending.Done()
			defer func() { <-b.publishSlots }()
			b.processMessage(msg, true)
		}()
		return
	}
	defer b.pending.Done()
	b.processMessage(msg, false)
}

// Let a healthy burst drain before switching to inbox-only processing.
// Wait once per continuous stall so a broker outage cannot throttle every receipt.
func (b *MQTTBridge) reservePublisher() bool {
	select {
	case b.publishSlots <- struct{}{}:
		b.publishStalled.Store(false)
		return true
	default:
	}
	if b.publishStalled.Load() {
		return false
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case b.publishSlots <- struct{}{}:
		return true
	case <-timer.C:
		b.publishStalled.Store(true)
	case <-b.ctx.Done():
	}
	return false
}

func (b *MQTTBridge) processMessage(msg mqtt.Message, publishImmediately bool) {
	env, err := contracts.DecodeEnvelope(msg.Payload())
	if err != nil {
		b.deadLetter(msg, contracts.StageMQTTDecode, err, false)
		return
	}
	tenant, device, _, ok := contracts.ParseDeviceTopic(msg.Topic())
	if !ok || tenant != env.TenantID || device != env.DeviceID {
		b.deadLetter(msg, contracts.StageMQTTIdentity, errIdentityMismatch, false)
		return
	}
	start := time.Now()
	result := b.receiveTelemetry(telemetry.FromEnvelope(env))
	b.metrics.ObserveStage("telemetry_admission", start)
	durable := false
	switch result.Outcome {
	case telemetry.Archived:
		msg.Ack()
		if b.metrics != nil {
			b.metrics.IncMQTTBridge("archived")
		}
		return
	case telemetry.Denied, telemetry.Rejected:
		msg.Ack()
		if b.metrics != nil {
			b.metrics.IncMQTTBridge("rejected")
		}
		return
	case telemetry.Invalid:
		b.deadLetter(msg, contracts.StageMQTTDecode, result.Err, false)
		return
	case telemetry.Stored, telemetry.Duplicate:
		durable = true
		msg.Ack()
	case telemetry.Retry, telemetry.Recover:
		if result.Err != nil {
			log.Printf("mqtt bridge inbox write error: msg=%s err=%v", env.MsgID, result.Err)
		}
	default:
		b.fail(errors.New("unknown telemetry admission outcome"))
		return
	}
	if durable && !publishImmediately {
		if b.metrics != nil {
			b.metrics.IncMQTTBridge("deferred")
		}
		return
	}
	if !b.awaitKafka(durable) {
		return
	}
	if err := b.publisher.PublishTelemetry(b.ctx, result.Record); err != nil {
		b.recordFailure(msg, contracts.StageMQTTKafka, err, durable, result.Record.ReceivedAt)
		return
	}
	if !durable {
		msg.Ack()
	}
	if b.metrics != nil {
		b.metrics.IncMQTTBridge("ok")
	}
}

func (b *MQTTBridge) receiveTelemetry(rec telemetry.Record) telemetry.Admission {
	if b.admitTelemetry == nil {
		return telemetry.HistoryOnly(rec, nil)
	}
	var result telemetry.Admission
	b.persistUntilKafkaReady(func(ctx context.Context) error {
		result = b.admitTelemetry(ctx, rec)
		if result.Outcome == telemetry.Retry {
			rec = result.Record
			return result.Err
		}
		return nil
	})
	return result
}

// A pending Kafka startup must not strand a delivery when PostgreSQL recovers.
// Retry within the original handler so admission stays bounded and only one
// durable outcome is acknowledged for this delivery.
func (b *MQTTBridge) persistUntilKafkaReady(write func(context.Context) error) error {
	for delay := 250 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		ctx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
		err := write(ctx)
		cancel()
		if err == nil || b.kafkaReady == nil {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-b.kafkaReady:
			timer.Stop()
			return err
		case <-b.ctx.Done():
			timer.Stop()
			return b.ctx.Err()
		case <-timer.C:
		}
	}
}

// Committed inbox rows can go directly to Worker compensation while Kafka is
// starting. Other deliveries stay unacknowledged until a sink can accept them.
func (b *MQTTBridge) awaitKafka(durable bool) bool {
	if b.kafkaReady == nil {
		return true
	}
	if durable {
		select {
		case <-b.kafkaReady:
			return true
		default:
			if b.metrics != nil {
				b.metrics.IncMQTTBridge("deferred")
			}
			return false
		}
	}
	select {
	case <-b.kafkaReady:
		return true
	case <-b.ctx.Done():
		return false
	}
}

func (b *MQTTBridge) deadLetter(msg mqtt.Message, stage string, cause error, durable bool) {
	b.recordFailure(msg, stage, cause, durable, time.Time{})
}

func (b *MQTTBridge) recordFailure(msg mqtt.Message, stage string, cause error, durable bool, received time.Time) {
	record := kafka.Message{Topic: msg.Topic(), Value: msg.Payload(), Time: received}
	if b.metrics != nil {
		b.metrics.IncMQTTBridge("error")
	}
	log.Printf("mqtt bridge error: topic=%s stage=%s err=%v", msg.Topic(), stage, cause)
	if !durable && b.deadLetters != nil {
		body, err := encodeDeadLetter(record, stage, cause)
		if err == nil {
			err = b.persistUntilKafkaReady(func(ctx context.Context) error {
				return b.deadLetters.EnqueueMQTTDeadLetter(ctx, record.Topic, stage, body)
			})
		}
		if err == nil {
			msg.Ack()
			return
		}
		if b.ctx.Err() != nil {
			return
		}
		log.Printf("mqtt dead-letter outbox insert failed: %v", err)
	}
	if !b.awaitKafka(durable) {
		return
	}
	if err := publishDeadLetter(b.ctx, b.dlqWriter, record, stage, cause, b.metrics); err != nil {
		// PostgreSQL inbox rows are retried by the worker's compensation scan.
		// Otherwise fail the ingestor and leave this MQTT delivery unacknowledged.
		if !durable {
			b.fail(fmt.Errorf("mqtt message not persisted: %w", err))
		}
		log.Printf("mqtt bridge dead-letter error: %v", err)
		return
	}
	if !durable {
		msg.Ack()
	}
}

func (b *MQTTBridge) fail(err error) {
	b.readiness.stop()
	select {
	case b.errCh <- err:
	default:
	}
}

// stop closes admission before waiting so no callback can race WaitGroup.Add.
// A bounded drain precedes cancellation; persisted inbox rows survive a forced stop.
func (b *MQTTBridge) stop() {
	b.readiness.stop()
	b.mu.Lock()
	b.stopping = true
	b.mu.Unlock()
	done := make(chan struct{})
	go func() { b.pending.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		b.cancel()
		<-done
	}
	b.cancel()
	b.client.Disconnect(250)
	if b.dlqWriter != nil {
		_ = b.dlqWriter.Close()
	}
}

func (b *MQTTBridge) CheckReady(context.Context) error {
	if b == nil || b.client == nil || !b.client.IsConnectionOpen() || !b.readiness.ready() {
		return errors.New("MQTT telemetry subscription is not ready")
	}
	return nil
}

func (b *MQTTBridge) Run(ctx context.Context) error {
	if b == nil || b.client == nil {
		return nil
	}
	defer b.stop()
	if b.deadLetters != nil && b.dlqWriter != nil {
		drainCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); b.drainDeadLetters(drainCtx) }()
		defer func() { cancel(); <-done }()
	}
	if b.prepareKafka != nil {
		prepareCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := PrepareKafka(prepareCtx, b.metrics, b.prepareKafka); err != nil && prepareCtx.Err() == nil {
				b.fail(err)
			}
		}()
		defer func() { cancel(); <-done }()
	}
	token := b.client.Connect()
	for !token.WaitTimeout(100 * time.Millisecond) {
		select {
		case <-ctx.Done():
			return nil
		case err := <-b.errCh:
			return err
		default:
		}
	}
	if err := token.Error(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return nil
	case err := <-b.errCh:
		return err
	}
}
