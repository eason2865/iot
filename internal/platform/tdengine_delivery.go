package platform

import (
	"context"
	"errors"
	"log"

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
	MarkTelemetryTDengineRejected(context.Context, telemetry.Record, string) error
	MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error
}

// A marker failure leaves the receipt available for another scan. It must
// never turn a successful sink write into a Kafka dead letter.
type tdengineResult struct {
	writeErr  error
	rejection string
	markErr   error
}

func (w *TDengineWriter) writeAndMark(ctx context.Context, rec telemetry.Record, marker telemetryCompletionMarker) tdengineResult {
	result := tdengineResult{writeErr: w.WriteTelemetryContext(ctx, rec)}
	if result.writeErr != nil {
		if errors.Is(result.writeErr, errTDengineNotReady) {
			return result
		}
		log.Printf(LogTDengineWriteError+": msg=%s err=%v", rec.MsgID, result.writeErr)
		result.rejection = tdengineRejection(result.writeErr)
		if result.rejection == "" {
			return result
		}
		result.markErr = marker.MarkTelemetryTDengineRejected(ctx, rec, result.rejection)
	} else {
		result.markErr = marker.MarkTelemetryTDengineWrittenContext(ctx, rec.MsgID, rec.TenantID, rec.DeviceID)
	}
	if result.markErr != nil {
		log.Printf(LogTDengineReceiptMarkError+": msg=%s rejection=%q err=%v", rec.MsgID, result.rejection, result.markErr)
	}
	return result
}
