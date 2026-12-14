package platform

import (
	"context"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// Only committed model rejections carry this marker. Storage failures remain retryable.
var errTelemetryRejected = telemetry.ErrRejected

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
