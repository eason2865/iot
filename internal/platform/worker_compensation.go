package platform

import (
	"context"
	"log"
	"time"

	"iot/internal/telemetry"
)

// TDengine compensation scan: rows whose PostgreSQL record never got its
// TDengine write confirmed (tdengine_written = FALSE) are retried in the
// background, so a transient TDengine outage heals without a DLQ replay or
// manual SQL. minAge keeps the scan away from rows the consumer is still
// processing.
const (
	tdengineCompensateInterval = 30 * time.Second
	tdengineCompensateMinAge   = 2 * time.Minute
)

// compensateUnwrittenTelemetry periodically rewrites PostgreSQL telemetry rows
// whose TDengine write never landed. It is best-effort by design: failures are
// logged and retried after backoff, so a TDengine outage never blocks or
// kills the main consumers. The tenant allowlist applies here too — a scoped
// worker must not write another tenant's rows.
func (w *Worker) compensateUnwrittenTelemetry(ctx context.Context) {
	// The command and MQTT loops can run while this sink is offline.
	for w.tdengine.schemaPending.Load() {
		if err := w.tdengine.prepare(ctx); err == nil {
			break
		} else if ctx.Err() == nil {
			log.Printf("TDengine initialization pending: %v", err)
			w.metrics.IncDeviceWorker("telemetry_compensate", "init_error")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
	var cursor telemetry.ScanCursor
	tenants := make([]string, 0, len(w.tenantAllowlist))
	for tenant := range w.tenantAllowlist {
		tenants = append(tenants, tenant)
	}
	for ctx.Err() == nil {
		delay := tdengineCompensateInterval
		now := time.Now()
		afterID, probe := cursor.Start(now)
		scanCtx, cancelScan := context.WithTimeout(ctx, 5*time.Second)
		rows, nextID, err := w.compensation.ClaimUnwrittenTelemetry(scanCtx, tdengineCompensateMinAge, afterID, tenants, telemetry.MaxClaimSize)
		cancelScan()
		if err != nil {
			log.Printf("tdengine compensation scan error: %v", err)
			w.metrics.IncDeviceWorker("telemetry_compensate", "scan_error")
		} else {
			// Keep one page in flight per worker, bounded by the database lease.
			writeCtx, cancel := context.WithTimeout(ctx, time.Minute)
			finished := w.compensateTelemetryRows(writeCtx, rows, w.compensation)
			cancel()
			if finished && cursor.Finish(time.Now(), probe, nextID, len(rows) == 0) {
				delay = 100 * time.Millisecond
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

type telemetryCompensationStore interface {
	telemetryCompletionMarker
	ClaimUnwrittenTelemetry(context.Context, time.Duration, int64, []string, int) ([]telemetry.Record, int64, error)
}

var _ telemetryCompensationStore = (*PostgresStore)(nil)

type telemetryCompletionMarker interface {
	MarkTelemetryTDengineRejected(context.Context, telemetry.Record, string) error
	MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error
}

// False preserves the scan cursor for transient sink failures. Permanent input
// violations are excluded from automatic retries until explicitly requeued.
func (w *Worker) compensateTelemetryRows(ctx context.Context, rows []telemetry.Record, marker telemetryCompletionMarker) bool {
	for _, rec := range rows {
		if ctx.Err() != nil {
			return false
		}
		if !w.tenantAllowed(rec.TenantID) {
			continue
		}
		if err := w.tdengine.WriteTelemetryContext(ctx, rec); err != nil {
			log.Printf("tdengine compensation write error: msg=%s err=%v", rec.MsgID, err)
			if reason := tdengineRejection(err); reason != "" {
				if markErr := marker.MarkTelemetryTDengineRejected(ctx, rec, reason); markErr != nil {
					log.Printf("tdengine rejection mark error: msg=%s err=%v", rec.MsgID, markErr)
					w.metrics.IncDeviceWorker("telemetry_compensate", "mark_error")
				}
				w.metrics.IncDeviceWorker("telemetry_compensate", "permanent_error")
				continue
			}
			w.metrics.IncDeviceWorker("telemetry_compensate", "transient_error")
			return false
		}
		if err := marker.MarkTelemetryTDengineWrittenContext(ctx, rec.MsgID, rec.TenantID, rec.DeviceID); err != nil {
			log.Printf("tdengine compensation mark error: msg=%s err=%v", rec.MsgID, err)
			w.metrics.IncDeviceWorker("telemetry_compensate", "mark_error")
			continue
		}
		w.metrics.IncDeviceWorker("telemetry_compensate", "ok")
	}
	return true
}
