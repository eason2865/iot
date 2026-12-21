package platform

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

func (w *Worker) consumeTelemetry(ctx context.Context) error {
	return w.consume(ctx, w.telemetryReader, "telemetry", 16, w.handleTelemetry)
}

// Process a lane in order. Even if a later record fails, mark and commit
// only its successful prefix. Never wait for the next message to fill a batch.
func (w *Worker) handleTelemetry(ctx context.Context, batch []kafka.Message) error {
	if len(batch) > 1 && w.tdengine != nil && w.compensation != nil && w.writePendingBatch(ctx, batch) {
		return w.telemetryReader.CommitMessages(ctx, batch...)
	}
	pending := make([]telemetry.Record, 0, len(batch))
	var err error
	for i, msg := range batch {
		if err = ctx.Err(); err == nil {
			err = w.deliverTelemetry(ctx, msg, &pending)
		}
		if err != nil {
			batch = batch[:i]
			break
		}
	}
	if len(pending) > 0 {
		// The sink already persisted these rows. A failed marker remains
		// recoverable from the inbox and must not turn into a dead letter.
		w.confirmTelemetry(ctx, pending)
	}
	if len(batch) > 0 {
		if commitErr := w.telemetryReader.CommitMessages(ctx, batch...); commitErr != nil {
			return errors.Join(err, commitErr)
		}
	}
	return err
}

// Batch only pending, already durable notifications. On any uncertainty
// use the ordered single-message path to resolve each result and DLQ offset.
// TDengine's (timestamp, message ID) key makes partial writes safe to retry.
func (w *Worker) writePendingBatch(ctx context.Context, batch []kafka.Message) bool {
	if w.tdengine.schemaPending.Load() {
		return false
	}
	started := time.Now()
	request := make([]telemetry.Record, len(batch))
	for i, msg := range batch {
		if len(msg.Value) > 64<<10 {
			return false
		}
		rec, err := telemetry.Decode(msg.Value)
		if err != nil || !w.tenantAllowed(rec.TenantID) {
			return false
		}
		for _, prev := range request[:i] {
			if prev.MsgID == rec.MsgID && prev.DeviceID == rec.DeviceID && prev.TenantID == rec.TenantID {
				return false
			}
		}
		request[i] = rec
	}
	start := time.Now()
	rows, err := w.compensation.ReadPendingTelemetry(ctx, request)
	w.metrics.observeStage("telemetry_receipt", start)
	if err != nil || len(rows) != len(batch) {
		return false
	}
	if err := w.tdengine.writeTelemetryBatch(ctx, rows); err != nil {
		return false
	}
	w.confirmTelemetry(ctx, rows)
	for _, msg := range batch {
		if !msg.Time.IsZero() {
			w.metrics.observeDuration("telemetry_kafka_age", started.Sub(msg.Time))
		}
	}
	return true
}

func (w *Worker) deliverTelemetry(ctx context.Context, msg kafka.Message, pending *[]telemetry.Record) error {
	w.metrics.observeStage("telemetry_kafka_age", msg.Time)
	rec, err := telemetry.Decode(msg.Value)
	if err != nil {
		log.Printf("telemetry decode error: %v", err)
		w.metrics.IncDeviceWorker("telemetry", "error")
		return publishDeadLetter(ctx, w.dlqWriter, msg, contracts.StageTelemetryDecode, err, w.metrics)
	}
	if !w.tenantAllowed(rec.TenantID) {
		// The subscription is a wildcard, so an allowlisted worker still
		// receives other tenants' traffic. Drop it explicitly and make the
		// drop visible: a silently skipped tenant looks like data loss.
		log.Printf("telemetry skipped: tenant not in allowlist: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
		w.metrics.IncDeviceWorker("telemetry", "filtered")
		return nil
	}
	storedRec := rec
	if w.store != nil {
		start := time.Now()
		stored, err := w.store.RestoreTelemetryContext(ctx, rec)
		w.metrics.observeStage("telemetry_receipt", start)
		if errors.Is(err, telemetry.ErrRejected) {
			return nil
		}
		if err != nil && !IsTelemetryDuplicate(err) {
			log.Printf("telemetry store error: %v", err)
			w.metrics.IncDeviceWorker("telemetry", "error")
			return publishDeadLetter(ctx, w.dlqWriter, msg, contracts.StageTelemetryPostgres, err, w.metrics)
		}
		if !stored.Pending() {
			return w.finishReceipt(ctx, msg, stored)
		}
		storedRec = stored
	}
	if w.tdengine != nil {
		// A replay in the same burst can still read a pending receipt.
		for _, r := range *pending {
			if storedRec.ReceiptID != 0 && storedRec.ReceiptID == r.ReceiptID && storedRec.ReceivedAt.Equal(r.ReceivedAt) {
				return nil
			}
		}
		result := w.tdengine.writeOrReject(ctx, storedRec, w.compensation)
		if errors.Is(result.writeErr, errTDengineNotReady) && w.store != nil {
			// The PostgreSQL receipt can be completed by compensation.
			w.metrics.IncDeviceWorker("telemetry", "deferred")
			return nil
		}
		if result.markErr != nil {
			return result.markErr
		}
		if result.state.Rejection != "" {
			w.metrics.IncDeviceWorker("telemetry", "error")
			storedRec.SinkState = result.state
			return w.finishReceipt(ctx, msg, storedRec)
		}
		if result.writeErr != nil {
			w.metrics.IncDeviceWorker("telemetry", "error")
			return publishDeadLetter(ctx, w.dlqWriter, msg, contracts.StageTelemetryTDengine, result.writeErr, w.metrics)
		}
		if !result.state.TDengineWritten {
			storedRec.Payload, storedRec.Measurements = nil, nil
			*pending = append(*pending, storedRec)
			return nil
		}
	}
	w.metrics.IncDeviceWorker("telemetry", "ok")
	return nil
}

// A successful sink write with a missing receipt marker is recoverable
// from PostgreSQL. Count it separately without republishing or blocking Kafka.
func (w *Worker) confirmTelemetry(ctx context.Context, records []telemetry.Record) {
	outcome := "ok"
	if err := w.tdengine.markWritten(ctx, w.compensation, records...); err != nil {
		outcome = "mark_error"
	}
	for range records {
		w.metrics.IncDeviceWorker("telemetry", outcome)
	}
}

// Commit only after a permanent rejection has reached both stores.
// Compensation alone does not synthesize a Kafka record.
func (w *Worker) finishReceipt(ctx context.Context, msg kafka.Message, rec telemetry.Record) error {
	if rec.Rejection != "" && !rec.DeadLetterSent {
		if err := publishDeadLetter(ctx, w.dlqWriter, msg, contracts.StageTelemetryTDengine, errors.New(rec.Rejection), w.metrics); err != nil {
			return err
		}
		if err := w.store.MarkTelemetryDeadLetterSent(ctx, rec); err != nil {
			return err
		}
	}
	return nil
}
