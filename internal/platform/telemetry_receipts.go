package platform

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"iot/internal/telemetry"

	"iot/internal/contracts"
)

// Only committed model rejections carry this marker. Storage failures remain retryable.
var errTelemetryRejected = fmt.Errorf("%w: permanently rejected telemetry", contracts.ErrInvalidEnvelope)

func (s *PostgresStore) TelemetryReceipts(ctx context.Context, tenant, device string, ids []string) (contracts.TelemetryReceipts, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	var result contracts.TelemetryReceipts
	rows, err := s.db.QueryContext(ctx, `SELECT msg_id, '' AS reason FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND msg_id=ANY($3::text[])
		UNION ALL SELECT msg_id, reason FROM telemetry_rejections WHERE tenant_id=$1 AND device_id=$2 AND msg_id=ANY($3::text[])`, tenant, device, ids)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, reason string
		if err := rows.Scan(&id, &reason); err != nil {
			return result, err
		}
		if reason == "" {
			result.MessageIDs = append(result.MessageIDs, id)
			continue
		}
		if result.Rejected == nil {
			result.Rejected = make(map[string]string)
		}
		result.Rejected[id] = reason
	}
	return result, rows.Err()
}

// The caller holds the identity lock. An existing acceptance always wins.
func rejectModelSample(ctx context.Context, tx *sql.Tx, rec telemetry.Record, reason string) (telemetry.Record, error) {
	stored, lookupErr := readTelemetryReceipt(ctx, tx, rec)
	if lookupErr == nil {
		return stored, ErrDuplicateTelemetry
	}
	if !errors.Is(lookupErr, sql.ErrNoRows) {
		return telemetry.Record{}, lookupErr
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO telemetry_rejections (tenant_id, device_id, msg_id, ts, received_at, payload, reason)
			VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
		rec.TenantID, rec.DeviceID, rec.MsgID, rec.Ts, rec.ReceivedAt, []byte(rec.Payload), reason); err != nil {
		return telemetry.Record{}, err
	}
	if err := tx.Commit(); err != nil {
		return telemetry.Record{}, err
	}
	return telemetry.Record{}, fmt.Errorf("%w: %s", errTelemetryRejected, reason)
}
