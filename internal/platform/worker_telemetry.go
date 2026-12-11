package platform

import (
	"context"
	"errors"
	"log"

	"github.com/segmentio/kafka-go"
)

func (w *Worker) consumeTelemetry(ctx context.Context) error {
	return w.consume(ctx, w.telemetryReader, "telemetry", w.handleTelemetry)
}

func (w *Worker) handleTelemetry(ctx context.Context, msg kafka.Message) error {
	rec, err := DecodeTelemetryRecord(msg.Value)
	if err != nil {
		log.Printf("telemetry decode error: %v", err)
		w.metrics.IncDeviceWorker("telemetry", "error")
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, StageTelemetryDecode, err, w.metrics)
	}
	if !w.tenantAllowed(rec.TenantID) {
		// The subscription is a wildcard, so an allowlisted worker still
		// receives other tenants' traffic. Drop it explicitly and make the
		// drop visible: a silently skipped tenant looks like data loss.
		log.Printf("telemetry skipped: tenant not in allowlist: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
		w.metrics.IncDeviceWorker("telemetry", "filtered")
		return w.telemetryReader.CommitMessages(ctx, msg)
	}
	log.Printf("telemetry consumed: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
	storedRec := rec
	if w.store != nil {
		stored, err := w.store.RestoreTelemetryContext(ctx, rec)
		if errors.Is(err, errTelemetryRejected) {
			return w.telemetryReader.CommitMessages(ctx, msg)
		}
		if err != nil && !IsTelemetryDuplicate(err) {
			log.Printf("telemetry store error: %v", err)
			w.metrics.IncDeviceWorker("telemetry", "error")
			return commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, StageTelemetryPostgres, err, w.metrics)
		}
		if stored.TDengineWritten {
			return w.telemetryReader.CommitMessages(ctx, msg)
		}
		storedRec = stored
	}
	if w.tdengine != nil {
		if err := w.tdengine.WriteTelemetryContext(ctx, storedRec); err != nil {
			if w.store != nil && errors.Is(err, errTDengineNotReady) {
				// PostgreSQL already owns this sample and the compensation lease.
				w.metrics.IncDeviceWorker("telemetry", "deferred")
				return w.telemetryReader.CommitMessages(ctx, msg)
			}
			log.Printf("tdengine write error: %v", err)
			w.metrics.IncDeviceWorker("telemetry", "error")
			return commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, StageTelemetryTDengine, err, w.metrics)
		}
		// Persist TDengine completion so a later replay does not rewrite it.
		if marker, ok := w.store.(telemetryCompletionMarker); ok {
			if err := marker.MarkTelemetryTDengineWrittenContext(ctx, storedRec.MsgID, storedRec.TenantID, storedRec.DeviceID); err != nil {
				log.Printf("tdengine completion mark error: %v", err)
			}
		}
	}
	w.metrics.IncDeviceWorker("telemetry", "ok")
	return w.telemetryReader.CommitMessages(ctx, msg)
}
