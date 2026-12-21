package platform

import (
	"context"
	"errors"
	"log"
	"time"

	"iot/internal/telemetry"
)

// The console recognizes these fixed event names and strips the dynamic fields.
const (
	LogTDengineInitializationPending = "TDengine initialization pending"
	LogTDengineWriteError            = "tdengine write error"
	LogTDengineReceiptMarkError      = "tdengine receipt mark error"
	LogTDengineCompensationScanError = "tdengine compensation scan error"
)

type telemetryCompletionMarker interface {
	MarkTelemetryTDengineRejected(context.Context, telemetry.Record, string) (telemetry.SinkState, error)
	MarkTelemetryTDengineWrittenContext(ctx context.Context, records ...telemetry.Record) error
}

// A marker failure leaves the receipt available for another scan. It must
// never turn a successful sink write into a Kafka dead letter.
type tdengineResult struct {
	writeErr error
	state    telemetry.SinkState
	markErr  error
}

// Successful writes may be confirmed together. Persist a permanent rejection
// immediately so its source message can be sent to the DLQ.
func (w *TDengineWriter) writeOrReject(ctx context.Context, rec telemetry.Record, marker telemetryCompletionMarker) tdengineResult {
	start := time.Now()
	result := tdengineResult{writeErr: w.WriteTelemetryContext(ctx, rec)}
	w.metrics.observeStage("tdengine_write", start)
	if result.writeErr == nil || errors.Is(result.writeErr, errTDengineNotReady) {
		return result
	}
	log.Printf(LogTDengineWriteError+": msg=%s err=%v", rec.MsgID, result.writeErr)
	reason := tdengineRejection(result.writeErr)
	if reason == "" {
		return result
	}
	result.state, result.markErr = marker.MarkTelemetryTDengineRejected(ctx, rec, reason)
	if result.markErr == nil && result.state.TDengineWritten {
		result.writeErr = nil
	}
	if result.markErr != nil {
		log.Printf(LogTDengineReceiptMarkError+": msg=%s rejection=%q err=%v", rec.MsgID, reason, result.markErr)
	}
	return result
}

func (w *TDengineWriter) markWritten(ctx context.Context, marker telemetryCompletionMarker, records ...telemetry.Record) error {
	start := time.Now()
	err := confirmWrite(ctx, marker, records...)
	w.metrics.observeStage("telemetry_complete", start)
	if err != nil {
		log.Printf(LogTDengineReceiptMarkError+": first=%s count=%d err=%v", records[0].MsgID, len(records), err)
	}
	return err
}

// The sink already committed. Retry only the idempotent receipt update if
// its own deadline elapsed. A cancelled worker leaves recovery to the scan.
func confirmWrite(ctx context.Context, marker telemetryCompletionMarker, records ...telemetry.Record) error {
	err := marker.MarkTelemetryTDengineWrittenContext(ctx, records...)
	if operationTimedOut(ctx, err) {
		return marker.MarkTelemetryTDengineWrittenContext(ctx, records...)
	}
	return err
}
