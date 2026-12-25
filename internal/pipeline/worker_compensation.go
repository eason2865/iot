package pipeline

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
	w.metrics.SetWorkerComponent("tdengine_schema", false)
	for w.tdengine.SchemaPending() {
		if err := w.tdengine.Prepare(ctx); err == nil {
			break
		} else if ctx.Err() == nil {
			log.Printf(LogTDengineInitializationPending+": %v", err)
			w.metrics.IncDeviceWorker("telemetry_compensate", "init_error")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
	w.metrics.SetWorkerComponent("tdengine_schema", true)
	defer w.metrics.SetWorkerComponent("tdengine_schema", false)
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
			log.Printf(LogTDengineCompensationScanError+": %v", err)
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
	ReleaseUnattemptedTelemetry(context.Context, []telemetry.Record) error
	ReadPendingTelemetry(context.Context, []telemetry.Record) ([]telemetry.Record, error)
	ClaimUnwrittenTelemetry(context.Context, time.Duration, int64, []string, int) ([]telemetry.Record, int64, error)
}

// The claim is bounded by raw bytes. Also bound expansion to TDengine
// values: each measurement generates an additional child-table clause.
func compensationBatchSize(rows []telemetry.Record) int {
	const maxBytes, maxValues = 1 << 20, 512
	var bytes, values int
	for i, r := range rows {
		bytes += len(r.Payload)
		values += 1 + len(r.Measurements)
		if i > 0 && (bytes > maxBytes || values > maxValues) {
			return i
		}
	}
	return len(rows)
}

func (w *Worker) compensateTelemetryRows(ctx context.Context, rows []telemetry.Record, marker telemetryCompletionMarker) bool {
	for len(rows) > 0 && ctx.Err() == nil {
		n := compensationBatchSize(rows)
		batch := rows[:n]
		rows = rows[n:]
		if len(w.tenantAllowlist) > 0 {
			allowed := make([]telemetry.Record, 0, n)
			for _, r := range batch {
				if w.tenantAllowed(r.TenantID) {
					allowed = append(allowed, r)
				}
			}
			batch = allowed
		}
		if len(batch) > 0 && w.compensateBatch(ctx, batch, marker).deferred > 0 {
			// A failed write may have partially landed. Keep that entire batch
			// leased and release only later batches that never reached the sink.
			w.releaseUnattempted(ctx, rows)
			return false
		}
	}
	if len(rows) > 0 {
		w.releaseUnattempted(ctx, rows)
		return false
	}
	return true
}

func (w *Worker) releaseUnattempted(ctx context.Context, rows []telemetry.Record) {
	if len(rows) == 0 {
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := w.compensation.ReleaseUnattemptedTelemetry(cleanup, rows); err != nil {
		log.Printf("telemetry lease release error: %v", err)
		w.metrics.IncDeviceWorker("telemetry_compensate", "release_error")
	}
}

type compensationResult struct {
	written, rejected, markFailed, deferred int
}

func (r compensationResult) add(other compensationResult) compensationResult {
	r.written += other.written
	r.rejected += other.rejected
	r.markFailed += other.markFailed
	r.deferred += other.deferred
	return r
}

// Only permanent input errors warrant bisection. Do not multiply requests
// during an outage. The timestamp and message ID make partial writes replayable.
func (w *Worker) compensateBatch(ctx context.Context, rows []telemetry.Record, marker telemetryCompletionMarker) compensationResult {
	err := w.tdengine.WriteBatch(ctx, rows)
	result := compensationResult{}
	status := "ok"
	switch {
	case err == nil:
		if w.markWritten(ctx, marker, rows...) != nil {
			status = "mark_error"
			result.markFailed = len(rows)
		} else {
			result.written = len(rows)
		}
	case w.rejectionReason(err) == "":
		log.Printf(LogTDengineWriteError+": first=%s count=%d err=%v", rows[0].MsgID, len(rows), err)
		w.metrics.IncDeviceWorker("telemetry_compensate", "transient_error")
		return compensationResult{deferred: len(rows)}
	case len(rows) > 1:
		w.metrics.IncDeviceWorker("telemetry_compensate_batch", "split")
		mid := len(rows) / 2
		left := w.compensateBatch(ctx, rows[:mid], marker)
		if left.deferred > 0 || ctx.Err() != nil {
			left.deferred += len(rows) - mid
			return left
		}
		return left.add(w.compensateBatch(ctx, rows[mid:], marker))
	default:
		res := w.resolveWrite(ctx, rows[0], marker, err)
		if res.markErr != nil {
			status = "mark_error"
			result.markFailed = 1
		} else if res.state.Rejection != "" {
			status = "permanent_error"
			result.rejected = 1
		} else {
			result.written = 1
		}
	}
	for range rows {
		w.metrics.IncDeviceWorker("telemetry_compensate", status)
	}
	return result
}
