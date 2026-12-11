package platform

import (
	"context"
	"log"
	"time"
)

// TDengine compensation scan: rows whose PostgreSQL record never got its
// TDengine write confirmed (tdengine_written = FALSE) are retried in the
// background, so a transient TDengine outage heals without a DLQ replay or
// manual SQL. minAge keeps the scan away from rows the consumer is still
// processing.
const (
	tdengineCompensateInterval = 30 * time.Second
	tdengineCompensateMinAge   = 2 * time.Minute
	tdengineCompensateBatch    = 500
)

// compensateUnwrittenTelemetry periodically rewrites PostgreSQL telemetry rows
// whose TDengine write never landed. It is best-effort by design: failures are
// logged and retried on the next tick, so a TDengine outage never blocks or
// kills the main consumers. The tenant allowlist applies here too — a scoped
// worker must not write another tenant's rows.
func (w *Worker) compensateUnwrittenTelemetry(ctx context.Context) {
	scanner, ok := w.store.(interface {
		ClaimUnwrittenTelemetry(context.Context, time.Time, int64, []string, int) ([]TelemetryRecord, int64, error)
	})
	if !ok || scanner == nil {
		return
	}
	marker, ok := w.store.(telemetryCompletionMarker)
	if !ok || marker == nil {
		return
	}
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
	var afterID int64
	tenants := make([]string, 0, len(w.tenantAllowlist))
	for tenant := range w.tenantAllowlist {
		tenants = append(tenants, tenant)
	}
	ticker := time.NewTicker(tdengineCompensateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		cutoff := time.Now().UTC().Add(-tdengineCompensateMinAge)
		for remaining := tdengineCompensateBatch; remaining > 0 && ctx.Err() == nil; {
			scanCtx, cancelScan := context.WithTimeout(ctx, 5*time.Second)
			rows, nextID, err := scanner.ClaimUnwrittenTelemetry(scanCtx, cutoff, afterID, tenants, remaining)
			cancelScan()
			if err != nil {
				log.Printf("tdengine compensation scan error: %v", err)
				w.metrics.IncDeviceWorker("telemetry_compensate", "scan_error")
				break
			}
			if len(rows) == 0 {
				afterID = 0
				break
			}
			// Finish or abandon this page before its database lease expires.
			writeCtx, cancel := context.WithTimeout(ctx, time.Minute)
			finished := w.compensateTelemetryRows(writeCtx, rows, marker)
			cancel()
			if !finished {
				break
			}
			afterID = nextID
			remaining -= len(rows)
		}
	}
}

type telemetryCompletionMarker interface {
	MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error
}

// False preserves the scan cursor for transient sink failures. Permanent input
// violations remain pending in PostgreSQL but cannot block healthy later rows.
func (w *Worker) compensateTelemetryRows(ctx context.Context, rows []TelemetryRecord, marker telemetryCompletionMarker) bool {
	for _, rec := range rows {
		if ctx.Err() != nil {
			return false
		}
		if !w.tenantAllowed(rec.TenantID) {
			continue
		}
		if err := w.tdengine.WriteTelemetryContext(ctx, rec); err != nil {
			log.Printf("tdengine compensation write error: msg=%s err=%v", rec.MsgID, err)
			if isPermanentTDengineWriteError(err) {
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
		log.Printf("tdengine compensation wrote: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
		w.metrics.IncDeviceWorker("telemetry_compensate", "ok")
	}
	return true
}
