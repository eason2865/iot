package platform

import (
	"context"
	"errors"
	"log"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

func (w *Worker) consumeTelemetry(ctx context.Context) error {
	return w.consume(ctx, w.telemetryReader, "telemetry", w.handleTelemetry)
}

func (w *Worker) handleTelemetry(ctx context.Context, msg kafka.Message) error {
	rec, err := telemetry.Decode(msg.Value)
	if err != nil {
		log.Printf("telemetry decode error: %v", err)
		w.metrics.IncDeviceWorker("telemetry", "error")
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, contracts.StageTelemetryDecode, err, w.metrics)
	}
	if !w.tenantAllowed(rec.TenantID) {
		// The subscription is a wildcard, so an allowlisted worker still
		// receives other tenants' traffic. Drop it explicitly and make the
		// drop visible: a silently skipped tenant looks like data loss.
		log.Printf("telemetry skipped: tenant not in allowlist: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
		w.metrics.IncDeviceWorker("telemetry", "filtered")
		return w.telemetryReader.CommitMessages(ctx, msg)
	}
	storedRec := rec
	if w.store != nil {
		stored, err := w.store.RestoreTelemetryContext(ctx, rec)
		if errors.Is(err, telemetry.ErrRejected) {
			return w.telemetryReader.CommitMessages(ctx, msg)
		}
		if err != nil && !IsTelemetryDuplicate(err) {
			log.Printf("telemetry store error: %v", err)
			w.metrics.IncDeviceWorker("telemetry", "error")
			return commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, contracts.StageTelemetryPostgres, err, w.metrics)
		}
		if stored.TDengineWritten {
			return w.telemetryReader.CommitMessages(ctx, msg)
		}
		storedRec = stored
	}
	if w.tdengine != nil {
		result := w.tdengine.writeAndMark(ctx, storedRec, w.compensation)
		if errors.Is(result.writeErr, errTDengineNotReady) && w.store != nil {
			// The PostgreSQL receipt can be completed by compensation.
			w.metrics.IncDeviceWorker("telemetry", "deferred")
			return w.telemetryReader.CommitMessages(ctx, msg)
		}
		if result.writeErr != nil {
			w.metrics.IncDeviceWorker("telemetry", "error")
			return commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, contracts.StageTelemetryTDengine, result.writeErr, w.metrics)
		}
	}
	w.metrics.IncDeviceWorker("telemetry", "ok")
	return w.telemetryReader.CommitMessages(ctx, msg)
}
