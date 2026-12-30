package pipeline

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
	return w.consume(ctx, &w.telemetryReader, "telemetry", telemetryBatchSize, w.handleTelemetry)
}

// Process a lane in order. Even if a later record fails, mark and commit
// only its successful prefix.
func (w *Worker) handleTelemetry(ctx context.Context, batch []kafka.Message) error {
	var reread bool
	if len(batch) > 1 && w.tdengine != nil && w.compensation != nil {
		outcome := w.writePendingBatch(ctx, batch)
		w.metrics.ObserveTelemetryBatch(string(outcome), len(batch))
		switch outcome {
		case batchHit, batchDeferred, batchSchemaPending:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return w.telemetryReader.CommitMessages(ctx, batch...)
		case batchReadError, batchMiss, batchRejected:
			// All messages have passed decoding and the bulk read was attempted.
			reread = w.store != nil
		}
	}
	pending := make([]telemetry.Record, 0, len(batch))
	var err error
	for i, msg := range batch {
		if err = ctx.Err(); err == nil {
			if reread {
				w.metrics.IncDeviceWorker("telemetry_receipt", "reread")
			}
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

type batchOutcome string

const (
	batchSchemaPending batchOutcome = "schema_pending"
	batchLargePayload  batchOutcome = "large_payload"
	batchInvalid       batchOutcome = "invalid_or_filtered"
	batchDuplicate     batchOutcome = "duplicate"
	batchHit           batchOutcome = "hit"
	batchDeferred      batchOutcome = "deferred"
	batchReadError     batchOutcome = "read_error"
	batchMiss          batchOutcome = "receipt_miss"
	batchRejected      batchOutcome = "write_error"
)

// Only defer when every message has a durable, pending receipt.
// Missing receipts and permanent failures still require ordered resolution.
// TDengine's (timestamp, message ID) key makes partial writes safe to retry.
func (w *Worker) writePendingBatch(ctx context.Context, batch []kafka.Message) batchOutcome {
	started := time.Now()
	request := make([]telemetry.Record, len(batch))
	for i, msg := range batch {
		if len(msg.Value) > 64<<10 {
			return batchLargePayload
		}
		rec, err := telemetry.Decode(msg.Value)
		if err != nil || !w.tenantAllowed(rec.TenantID) {
			return batchInvalid
		}
		for _, prev := range request[:i] {
			if prev.MsgID == rec.MsgID && prev.DeviceID == rec.DeviceID && prev.TenantID == rec.TenantID {
				return batchDuplicate
			}
		}
		request[i] = rec
	}
	start := time.Now()
	rows, err := w.compensation.ReadPendingTelemetry(ctx, request)
	w.metrics.ObserveStage("telemetry_receipt", start)
	if err != nil {
		return batchReadError
	}
	if len(rows) != len(batch) {
		return batchMiss
	}
	// During startup only a complete, durable batch can be handed off to
	// compensation. Avoid one restore and one doomed sink call per row.
	if w.tdengine.SchemaPending() {
		for range rows {
			w.metrics.IncDeviceWorker("telemetry", "deferred")
		}
		return batchSchemaPending
	}
	if err := w.tdengine.WriteBatch(ctx, rows); err != nil {
		if w.rejectionReason(err) != "" {
			return batchRejected
		}
		log.Printf(LogTDengineWriteError+": first=%s count=%d err=%v", rows[0].MsgID, len(rows), err)
		for range rows {
			w.metrics.IncDeviceWorker("telemetry", "deferred")
		}
		return batchDeferred
	}
	w.confirmTelemetry(ctx, rows)
	for _, msg := range batch {
		if !msg.Time.IsZero() {
			w.metrics.ObserveDuration("telemetry_kafka_age", started.Sub(msg.Time))
		}
	}
	return batchHit
}

func (w *Worker) deliverTelemetry(ctx context.Context, msg kafka.Message, pending *[]telemetry.Record) error {
	w.metrics.ObserveStage("telemetry_kafka_age", msg.Time)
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
		w.metrics.ObserveStage("telemetry_receipt", start)
		if errors.Is(err, telemetry.ErrRejected) || errors.Is(err, telemetry.ErrArchived) {
			return nil
		}
		if err != nil && !telemetry.IsDuplicate(err) {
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
		result := w.writeOrReject(ctx, storedRec, w.compensation)
		if result.writeErr != nil && result.rejection == "" && w.store != nil && w.compensation != nil {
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
	if err := w.markWritten(ctx, w.compensation, records...); err != nil {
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
