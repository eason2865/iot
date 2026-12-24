package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	alarmpg "iot/internal/alarm/postgres"
	"iot/internal/contracts"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	telemetrypg "iot/internal/telemetry/postgres"
)

func (s *PostgresStore) RecordTelemetryContext(ctx context.Context, env contracts.Envelope) (telemetry.Record, error) {
	if err := ctx.Err(); err != nil {
		return telemetry.Record{}, err
	}
	result := s.AdmitTelemetryContext(ctx, telemetry.FromEnvelope(env))
	if errors.Is(result.Err, telemetry.ErrDeviceUnavailable) {
		return telemetry.Record{}, contracts.ErrNotFound
	}
	return result.Record, result.Err
}

// RestoreTelemetryContext preserves the server receive time from a trusted
// Kafka record. Public ingress stamps its own time via RecordTelemetryContext.
func (s *PostgresStore) RestoreTelemetryContext(ctx context.Context, rec telemetry.Record) (telemetry.Record, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	stored, err := telemetrypg.Restore(ctx, s.db, rec, persistSample)
	if errors.Is(err, telemetry.ErrDeviceUnavailable) {
		return telemetry.Record{}, contracts.ErrNotFound
	}
	return stored, err
}

func (s *PostgresStore) AdmitTelemetryContext(ctx context.Context, rec telemetry.Record) telemetry.Admission {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.Admit(ctx, s.db, rec, persistSample)
}

func persistSample(ctx context.Context, tx *sql.Tx, rec telemetry.Record) (telemetry.Record, error) {
	if err := contracts.ValidateTelemetryPayload(rec.Payload); err != nil {
		return telemetry.Record{}, err
	}
	rec.SinkState = telemetry.SinkState{}
	d, err := telemetrypg.LockSample(ctx, tx, rec)
	if err != nil {
		return telemetry.Record{}, err
	}
	model, err := lookupProductModel(ctx, tx, rec.TenantID, d.Product, d.ModelVersion)
	if err != nil {
		return telemetry.Record{}, err
	}
	measurements, err := model.Measurements(rec.Payload)
	if err != nil {
		reason := err.Error()
		if stored, err := telemetrypg.RejectSample(ctx, tx, rec, reason); err != nil {
			return stored, err
		}
		if err := tx.Commit(); err != nil {
			return telemetry.Record{}, err
		}
		return telemetry.Record{}, fmt.Errorf("%w: %s", telemetry.ErrRejected, reason)
	}
	// Persist the admission decision so incident queries see only live inputs.
	rec.Backfill = !rec.AppliesToLiveState(d.ActivationVersion)
	rec.ModelVersion, rec.Measurements = d.ModelVersion, measurements
	stored, err := telemetrypg.InsertReceipt(ctx, tx, rec)
	if err != nil {
		return stored, err
	}
	// Replaying data from a previous activation must not resurrect live state.
	if !stored.Backfill {
		if measurements != nil {
			if err := alarmpg.EvaluateSample(ctx, tx, stored, d.Product, d.ModelVersion, measurements); err != nil {
				return telemetry.Record{}, err
			}
		}
		if err := telemetrypg.ApplyLiveSample(ctx, tx, stored); err != nil {
			return telemetry.Record{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return telemetry.Record{}, err
	}
	return stored, nil
}

func (s *PostgresStore) TelemetryReceipts(ctx context.Context, tenant, device string, ids []string) (contracts.TelemetryReceipts, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.DeviceReceipts(ctx, s.db, tenant, device, ids)
}

func (s *PostgresStore) ReadPendingTelemetry(ctx context.Context, records []telemetry.Record) ([]telemetry.Record, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.ReadPendingBatch(ctx, s.db, records)
}

func (s *PostgresStore) MarkTelemetryTDengineWrittenContext(ctx context.Context, records ...telemetry.Record) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.MarkWritten(ctx, s.db, records...)
}

func (s *PostgresStore) MarkTelemetryTDengineRejected(ctx context.Context, rec telemetry.Record, reason string) (telemetry.SinkState, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.MarkRejected(ctx, s.db, rec, reason)
}

func (s *PostgresStore) MarkTelemetryDeadLetterSent(ctx context.Context, rec telemetry.Record) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.MarkDeadLetterSent(ctx, s.db, rec)
}

func (s *PostgresStore) ClaimUnwrittenTelemetry(ctx context.Context, minAge time.Duration, afterID int64, tenantIDs []string, limit int) ([]telemetry.Record, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return telemetrypg.ClaimUnwritten(ctx, s.db, minAge, afterID, tenantIDs, limit)
}

func (s *PostgresStore) ListTelemetryPageContext(ctx context.Context, page readmodel.PageRequest) ([]telemetry.Record, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := readmodel.NormalizeListRequest(page, "telemetry")
	if err != nil {
		return nil, "", err
	}
	afterAt, afterID, err := readmodel.DecodePageCursor(page, "telemetry")
	if err != nil {
		return nil, "", err
	}
	direction, operator := "DESC", "<"
	if page.Sort == "asc" {
		direction, operator = "ASC", ">"
	}
	var afterMillis any
	if page.Cursor != "" {
		afterMillis = afterAt.UnixMilli()
	}
	var startMillis, endMillis any
	if page.HasStartTime {
		startMillis = page.StartTime.UnixMilli()
	}
	if page.HasEndTime {
		endMillis = page.EndTime.UnixMilli()
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT msg_id,tenant_id,device_id,ts,type,version,payload,received_at,backfill
 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2
 AND ($3::bigint IS NULL OR ts >= $3) AND ($4::bigint IS NULL OR ts < $4)
 AND ($5='' OR type=$5) AND ($6::bigint IS NULL OR (ts,msg_id) %s ($6,$7))
 ORDER BY ts %s,msg_id %s LIMIT $8`, operator, direction, direction), page.TenantID, page.DeviceID, startMillis, endMillis, page.Type, afterMillis, afterID, page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	next := ""
	var budget responsePageBudget
	var out []telemetry.Record
	for rows.Next() {
		var rec telemetry.Record
		var payload []byte
		if err := rows.Scan(&rec.MsgID, &rec.TenantID, &rec.DeviceID, &rec.Ts, &rec.Type, &rec.Version, &payload, &rec.ReceivedAt, &rec.Backfill); err != nil {
			return nil, "", err
		}
		rec.Payload = json.RawMessage(payload)
		accepted, err := budget.accept(telemetryListBytes(rec), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = readmodel.EncodePageCursor(page, "telemetry", time.UnixMilli(last.Ts), last.MsgID)
			break
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}
