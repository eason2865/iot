package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/contracts"
)

// Allow both the bounded client enqueue/write and broker acknowledgement to
// finish before a different worker can recover an abandoned admission.
const mqttPublishTimeout = 5 * time.Second
const commandDeliveryLease = 15 * time.Second

func (w *Worker) consumeCommands(ctx context.Context) error {
	return w.consume(ctx, w.commandReader, "command", w.handleCommand)
}

func decodeCommandEvent(value []byte) (Command, error) {
	var cmd Command
	if err := json.Unmarshal(value, &cmd); err != nil {
		return Command{}, err
	}
	if cmd.DispatchAttempts < 0 {
		return Command{}, errors.New("negative command dispatchAttempts")
	}
	return cmd, nil
}

func (w *Worker) handleCommand(ctx context.Context, msg kafka.Message) error {
	cmd, err := decodeCommandEvent(msg.Value)
	if err != nil {
		log.Printf("command decode error: %v", err)
		w.metrics.IncDeviceWorker("command", "error")
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandDecode, err, w.metrics)
	}
	if !w.tenantAllowed(cmd.TenantID) {
		// See the telemetry path: an allowlisted worker still receives other
		// tenants' commands on a wildcard subscription.
		log.Printf("command skipped: tenant not in allowlist: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
		w.metrics.IncDeviceWorker("command", "filtered")
		return w.commandReader.CommitMessages(ctx, msg)
	}
	// Publish-side idempotency: Kafka redelivery, DLQ replay, or a
	// dispatcher requeue can present the same command event again after
	// the device already received it. The store status is the source of
	// truth — a command past 'published' must not be re-published, or the
	// device would execute it twice. 'created'/'published' still publish:
	// a requeue resets to 'created' on purpose, and a 'published' row
	// means the first downlink never completed.
	consumedAt := time.Now()
	storedCommand, deliver, lookupErr := w.commandForDelivery(ctx, cmd)
	if lookupErr != nil {
		return fmt.Errorf("command delivery lookup: %w", lookupErr)
	}
	if !deliver {
		w.metrics.IncDeviceWorker("command", "duplicate")
		return w.commandReader.CommitMessages(ctx, msg)
	}
	// Kafka is a delivery notification, not the authoritative command body or
	// retry counter. Use the persisted fields after identity/state checks.
	return w.deliverCommand(ctx, msg, storedCommand, consumedAt)
}

func (w *Worker) deliverCommand(ctx context.Context, msg kafka.Message, cmd Command, consumedAt time.Time) (retErr error) {
	ctx = commandDeliveryContext(ctx, msg.Headers, cmd.traceParent)
	ctx, span := startCommandSpan(ctx, "command.kafka.consume", cmd.ID, trace.SpanKindConsumer, trace.WithTimestamp(consumedAt))
	defer func() { endCommandSpan(span, retErr) }()
	commandElapsed(span, "iot.command.kafka_age_ms", msg.Time, consumedAt)
	log.Printf("command consumed: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
	if w.mqtt == nil {
		// No MQTT downlink configured: the command can never be delivered,
		// so treat it like a delivery failure instead of falling through
		// to the success path (which used to count "ok" and commit the
		// offset while the command never left the broker). The store has
		// no single-command mark-failed transition — only the batch
		// RecoverStaleCommands repair — so the tradeoff is: log the cause,
		// count an error, and commit. Committing avoids a poison-message
		// redelivery loop; the command keeps its current status and the
		// dispatcher's recovery scan remains responsible for requeue/fail.
		span.SetStatus(codes.Error, "mqtt unavailable")
		log.Printf("command undeliverable: mqtt downlink not configured: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
		w.metrics.IncDeviceWorker("command", "error")
		return w.commandReader.CommitMessages(ctx, msg)
	}

	topic, err := contracts.BuildCommandTopic(cmd.TenantID, cmd.DeviceID)
	if err != nil {
		span.SetStatus(codes.Error, "invalid command topic")
		log.Printf("command topic error: tenant=%s device=%s id=%s err=%v", cmd.TenantID, cmd.DeviceID, cmd.ID, err)
		w.metrics.IncDeviceWorker("command", "error")
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandTopic, err, w.metrics)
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
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandEncode, err, w.metrics)
	}
	if time.Until(cmd.deliveryUntil) <= 2*mqttPublishTimeout {
		return errors.New("insufficient MQTT command delivery lease remaining")
	}
	if !cmd.ExpiresAt.IsZero() && !time.Now().Before(cmd.ExpiresAt) {
		// The expiry sweep finalizes the command once this lease is clear.
		return w.commandReader.CommitMessages(ctx, msg)
	}
	err = w.publishMQTTCommand(ctx, cmd.ID, topic, payload)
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
		if dlqErr := commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandMQTT, err, w.metrics); dlqErr != nil {
			return dlqErr
		}
		if errors.Is(err, errCommandPublishUnconfirmed) {
			// Restart the client so a queued publish cannot resume on reconnect
			// after another worker recovers the lease.
			return err
		}
		return nil
	}
	if err := w.store.MarkCommandSentContext(ctx, cmd, time.Now().UTC().Add(w.ackTimeout)); err != nil {
		return fmt.Errorf("command mark sent: id=%s: %w", cmd.ID, err)
	}
	w.metrics.IncDeviceWorker("command", "ok")
	return w.commandReader.CommitMessages(ctx, msg)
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
