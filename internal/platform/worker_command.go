package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	"iot/internal/contracts"
)

// Allow both the bounded client enqueue/write and broker acknowledgement to
// finish before a different worker can recover an abandoned admission.
const mqttPublishTimeout = 5 * time.Second
const commandDeliveryLease = 15 * time.Second

var errRejoinCommandGroup = errors.New("command offset commit interrupted")

func (w *Worker) commitCommand(ctx context.Context, msg kafka.Message) error {
	err := w.commandReader.CommitMessages(ctx, msg)
	if err != nil && ctx.Err() == nil && (retryConsumerError(err) || errors.Is(err, io.EOF)) {
		return fmt.Errorf("%w: partition=%d offset=%d: %w", errRejoinCommandGroup, msg.Partition, msg.Offset, err)
	}
	return err
}

func (w *Worker) consumeCommands(ctx context.Context) error {
	for ctx.Err() == nil {
		var unconfirmed atomic.Bool
		err := w.consume(ctx, w.commandReader, "command", 1, func(ctx context.Context, batch []kafka.Message) error {
			err := w.handleCommand(ctx, batch[0])
			if errors.Is(err, errCommandPublishUnconfirmed) {
				unconfirmed.Store(true)
			}
			return err
		})
		// A different lane may have disconnected MQTT after the first error.
		if unconfirmed.Load() {
			return errors.Join(err, errCommandPublishUnconfirmed)
		}
		if !errors.Is(err, errRejoinCommandGroup) {
			return err
		}
		// All lanes have stopped. Rejoin from committed offsets, never submit
		// a stale offset to a new generation or repeat an MQTT publish here.
		// Admission fences replayed notices using the durable delivery attempt.
		log.Printf("command consumer rejoining: %v", err)
		w.metrics.IncDeviceWorker("command", "commit_error")
		cfg := w.commandReader.Config()
		_ = w.commandReader.Close()
		sleepBeforeKafkaRetry(ctx)
		if ctx.Err() == nil {
			w.commandReader = kafka.NewReader(cfg)
		}
	}
	return ctx.Err()
}

func (w *Worker) rejectCommand(ctx context.Context, msg kafka.Message, stage string, cause error) error {
	if err := publishDeadLetter(ctx, w.dlqWriter, msg, stage, cause, w.metrics); err != nil {
		return err
	}
	return w.commitCommand(ctx, msg)
}

func (w *Worker) handleCommand(ctx context.Context, msg kafka.Message) error {
	cmd, err := command.DecodeNotice(msg.Value)
	if err != nil {
		log.Printf("command decode error: %v", err)
		w.metrics.IncDeviceWorker("command", "error")
		return w.rejectCommand(ctx, msg, contracts.StageCommandDecode, err)
	}
	if !w.tenantAllowed(cmd.TenantID) {
		// See the telemetry path: an allowlisted worker still receives other
		// tenants' commands on a wildcard subscription.
		log.Printf("command skipped: tenant not in allowlist: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
		w.metrics.IncDeviceWorker("command", "filtered")
		return w.commitCommand(ctx, msg)
	}
	w.metrics.observeStage("command_kafka_age", msg.Time)
	consumedAt := time.Now()
	storedCommand, deliver, lookupErr := w.awaitAdmission(ctx, Command{ID: cmd.ID, TenantID: cmd.TenantID, DeviceID: cmd.DeviceID, DispatchAttempts: cmd.DispatchAttempts})
	w.metrics.observeStage("command_admission", consumedAt)
	if lookupErr != nil {
		return fmt.Errorf("command delivery lookup: %w", lookupErr)
	}
	if !deliver {
		w.metrics.IncDeviceWorker("command", "duplicate")
		return w.commitCommand(ctx, msg)
	}
	// Kafka is a delivery notification, not the authoritative command body or
	// retry counter. Use the persisted fields after identity/state checks.
	return w.deliverCommand(ctx, msg, storedCommand, consumedAt)
}

// A store deadline must not cancel the ACK, alarm and telemetry loops.
// Keep the partition offset pending and repeat the same notice. If the
// previous transaction committed, its delivery sequence fences this retry.
func (w *Worker) awaitAdmission(ctx context.Context, event Command) (Command, bool, error) {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 3*time.Second) {
		if err := w.waitForDownlink(ctx); err != nil {
			return Command{}, false, err
		}
		cmd, deliver, err := w.commandForDelivery(ctx, event)
		if !operationTimedOut(ctx, err) {
			return cmd, deliver, err
		}
		log.Printf("command delivery lookup timeout: id=%s retry=%s", event.ID, delay)
		w.metrics.IncDeviceWorker("command", "error")
		select {
		case <-ctx.Done():
			return Command{}, false, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (w *Worker) waitForDownlink(ctx context.Context) error {
	if w.mqtt == nil {
		return errors.New("MQTT downlink not configured")
	}
	if w.downlinkReady() {
		return ctx.Err()
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if w.downlinkReady() {
				return ctx.Err()
			}
		}
	}
}

func (w *Worker) deliverCommand(ctx context.Context, msg kafka.Message, cmd Command, consumedAt time.Time) (retErr error) {
	ctx = commandDeliveryContext(ctx, msg.Headers, cmd.TraceParent)
	ctx, span := startCommandSpan(ctx, "command.kafka.consume", cmd.ID, trace.SpanKindConsumer, trace.WithTimestamp(consumedAt))
	defer func() { endCommandSpan(span, retErr) }()
	commandElapsed(span, "iot.command.kafka_age_ms", msg.Time, consumedAt)
	topic, err := contracts.BuildCommandTopic(cmd.TenantID, cmd.DeviceID)
	if err != nil {
		span.SetStatus(codes.Error, "invalid command topic")
		log.Printf("command topic error: tenant=%s device=%s id=%s err=%v", cmd.TenantID, cmd.DeviceID, cmd.ID, err)
		w.metrics.IncDeviceWorker("command", "error")
		return w.rejectCommand(ctx, msg, contracts.StageCommandTopic, err)
	}
	payload, err := json.Marshal(CommandDownlink{
		ID:        cmd.ID,
		TenantID:  cmd.TenantID,
		DeviceID:  cmd.DeviceID,
		Status:    cmd.Status,
		Payload:   cmd.Payload,
		CreatedAt: cmd.CreatedAt,
		UpdatedAt: cmd.UpdatedAt,
		ExpiresAt: cmd.ExpiresAt,
	})
	if err != nil {
		span.SetStatus(codes.Error, "encoding failed")
		log.Printf("command marshal error: %v", err)
		w.metrics.IncDeviceWorker("command", "error")
		return w.rejectCommand(ctx, msg, contracts.StageCommandEncode, err)
	}
	if time.Until(cmd.DeliveryUntil) <= 2*mqttPublishTimeout {
		return errors.New("insufficient MQTT command delivery lease remaining")
	}
	if !cmd.PublishUntil.IsZero() && time.Until(cmd.PublishUntil) <= 0 {
		// The expiry sweep finalizes the command once this lease is clear.
		return w.commitCommand(ctx, msg)
	}
	start := time.Now()
	err = w.publishMQTTCommand(ctx, cmd.ID, topic, payload)
	w.metrics.observeStage("command_mqtt", start)
	if err != nil {
		span.SetStatus(codes.Error, "mqtt publish failed")
		log.Printf("mqtt publish error: %v", err)
		w.metrics.IncDeviceWorker("command", "error")
		if errors.Is(err, errCommandPublishUnconfirmed) {
			// Stop retries in the local client before another worker is eligible
			// to acquire the lease, even if dead-letter persistence is slow.
			w.mqtt.Disconnect(250)
		}
		// The broker may have accepted the packet even when its PUBACK never
		// arrived. Recovery waits for this admission lease to expire.
		if dlqErr := w.rejectCommand(ctx, msg, contracts.StageCommandMQTT, err); dlqErr != nil {
			return errors.Join(err, dlqErr)
		}
		if errors.Is(err, errCommandPublishUnconfirmed) {
			// Restart the client so a queued publish cannot resume on reconnect
			// after another worker recovers the lease.
			return err
		}
		return nil
	}
	// Repeating the completion update is fenced by the admission attempt.
	// Never retry the MQTT publish here.
	err = w.store.MarkCommandSentContext(ctx, cmd, w.ackTimeout)
	if operationTimedOut(ctx, err) {
		err = w.store.MarkCommandSentContext(ctx, cmd, w.ackTimeout)
	}
	if err != nil {
		return fmt.Errorf("command mark sent: id=%s: %w", cmd.ID, err)
	}
	w.metrics.IncDeviceWorker("command", "ok")
	return w.commitCommand(ctx, msg)
}

var errCommandPublishUnconfirmed = errors.New("mqtt command publish unconfirmed")

func (w *Worker) publishMQTTCommand(ctx context.Context, id, topic string, payload []byte) (err error) {
	_, span := startCommandSpan(ctx, "command.mqtt.publish", id, trace.SpanKindProducer)
	defer func() { endCommandSpan(span, err) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.mqtt.IsConnectionOpen() {
		return errors.New("mqtt command connection is not open")
	}
	token := w.mqtt.Publish(topic, 1, false, payload)
	if !token.WaitTimeout(mqttPublishTimeout) {
		return errCommandPublishUnconfirmed
	}
	if err := token.Error(); err != nil && !errors.Is(err, mqtt.ErrNotConnected) {
		return errors.Join(errCommandPublishUnconfirmed, err)
	}
	return token.Error()
}

func (w *Worker) commandForDelivery(ctx context.Context, event Command) (Command, bool, error) {
	if w.store == nil {
		return Command{}, false, errors.New("command store is not configured")
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd, err := w.store.AdmitCommandDelivery(lookupCtx, event, commandDeliveryLease)
	if IsNotFound(err) {
		return Command{}, false, nil
	}
	if err != nil {
		return Command{}, false, err
	}
	return cmd, true, nil
}
