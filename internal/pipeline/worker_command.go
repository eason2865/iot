package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	commandtrace "iot/internal/command/observe"
	"iot/internal/contracts"
)

// Allow both the bounded client enqueue/write and broker acknowledgement to
// finish before a different worker can recover an abandoned admission.
const mqttPublishTimeout = 5 * time.Second

var errRejoinCommandGroup = errors.New("command offset commit interrupted")

func (w *Worker) commitCommand(ctx context.Context, msg kafka.Message) error {
	err := w.commandReader.CommitMessages(ctx, msg)
	if err != nil && ctx.Err() == nil && (retryConsumerError(err) || errors.Is(err, io.EOF)) {
		return fmt.Errorf("%w: partition=%d offset=%d: %w", errRejoinCommandGroup, msg.Partition, msg.Offset, err)
	}
	return err
}

func (w *Worker) consumeCommands(ctx context.Context) error {
	return w.consume(ctx, &w.commandReader, "command", 1, func(ctx context.Context, batch []kafka.Message) error {
		return w.handleCommand(ctx, batch[0])
	})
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
	w.metrics.ObserveStage("command_kafka_age", msg.Time)
	consumedAt := time.Now()
	storedCommand, deliver, lookupErr := w.awaitAdmission(ctx, command.Record{ID: cmd.ID, TenantID: cmd.TenantID, DeviceID: cmd.DeviceID, DispatchAttempts: cmd.DispatchAttempts})
	w.metrics.ObserveStage("command_admission", consumedAt)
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
func (w *Worker) awaitAdmission(ctx context.Context, event command.Record) (command.Record, bool, error) {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 3*time.Second) {
		if err := w.waitForDownlink(ctx); err != nil {
			return command.Record{}, false, err
		}
		cmd, deliver, err := w.commandForDelivery(ctx, event)
		if !operationTimedOut(ctx, err) {
			return cmd, deliver, err
		}
		log.Printf("command delivery lookup timeout: id=%s retry=%s", event.ID, delay)
		w.metrics.IncDeviceWorker("command", "error")
		select {
		case <-ctx.Done():
			return command.Record{}, false, ctx.Err()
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

func (w *Worker) deliverCommand(ctx context.Context, msg kafka.Message, cmd command.Record, consumedAt time.Time) (retErr error) {
	ctx = commandDeliveryContext(ctx, msg.Headers, cmd.TraceParent)
	ctx, span := commandtrace.Start(ctx, "command.kafka.consume", cmd.ID, trace.SpanKindConsumer, trace.WithTimestamp(consumedAt))
	defer func() { commandtrace.End(span, retErr) }()
	commandtrace.Elapsed(span, "iot.command.kafka_age_ms", msg.Time, consumedAt)
	topic, err := contracts.BuildCommandTopic(cmd.TenantID, cmd.DeviceID)
	if err != nil {
		span.SetStatus(codes.Error, "invalid command topic")
		log.Printf("command topic error: tenant=%s device=%s id=%s err=%v", cmd.TenantID, cmd.DeviceID, cmd.ID, err)
		w.metrics.IncDeviceWorker("command", "error")
		return w.rejectCommand(ctx, msg, contracts.StageCommandTopic, err)
	}
	payload, err := json.Marshal(command.Downlink{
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
		// Nothing has been sent. The committed admission fences this notice,
		// and recovery owns the next attempt once the lease elapses.
		span.SetStatus(codes.Error, "insufficient time to start MQTT delivery")
		w.metrics.IncDeviceWorker("command", "deferred")
		return w.commitCommand(ctx, msg)
	}
	if !cmd.PublishUntil.IsZero() && time.Until(cmd.PublishUntil) <= 0 {
		// The expiry sweep finalizes the command once this lease is clear.
		return w.commitCommand(ctx, msg)
	}
	start := time.Now()
	err = w.publishMQTTCommand(ctx, cmd.ID, topic, payload)
	w.metrics.ObserveStage("command_mqtt", start)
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
	_, span := commandtrace.Start(ctx, "command.mqtt.publish", id, trace.SpanKindProducer)
	defer func() { commandtrace.End(span, err) }()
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

func (w *Worker) commandForDelivery(ctx context.Context, event command.Record) (command.Record, bool, error) {
	if w.store == nil {
		return command.Record{}, false, errors.New("command store is not configured")
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd, err := w.store.AdmitCommandDelivery(lookupCtx, event, command.DeliveryLease)
	if contracts.IsNotFound(err) {
		return command.Record{}, false, nil
	}
	if err != nil {
		return command.Record{}, false, err
	}
	return cmd, true, nil
}
