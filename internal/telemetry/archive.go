package telemetry

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"time"

	"iot/internal/contracts"
)

type ArchiveStats struct {
	Exported, Skipped int64
}

// ExportWindow streams a single statement snapshot ordered by receipt time.
// NULL rows count unresolved receipts without fetching their payloads.
// Exporting never removes a receipt or changes its deduplication key.
func ExportWindow(ctx context.Context, db *sql.DB, tenant string, from, to time.Time, out io.Writer) (ArchiveStats, error) {
	var stats ArchiveStats
	if !contracts.IsValidTenantID(tenant) || !from.Before(to) || to.Sub(from) > 31*24*time.Hour || from.Nanosecond()%1000 != 0 || to.Nanosecond()%1000 != 0 {
		return stats, errors.New("expected tenant and increasing receipt times within 31 days at microsecond precision")
	}
	rows, err := db.QueryContext(ctx, `SELECT CASE WHEN tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 THEN json_build_object('tenantId',tenant_id,'deviceId',device_id,'msgId',msg_id,
 'ts',ts,'type',type,'version',version,'receivedAt',to_char(received_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
 'modelVersion',model_version,'activationVersion',activation_version,'backfill',backfill,'payload',payload)::text END
 FROM telemetry_records WHERE tenant_id=$1 AND received_at >= $2 AND received_at < $3 ORDER BY received_at,id`, tenant, from, to)
	if err != nil {
		return stats, err
	}
	defer rows.Close()
	for rows.Next() {
		var line []byte
		if err := rows.Scan(&line); err != nil {
			return stats, err
		}
		if line == nil {
			stats.Skipped++
			continue
		}
		if _, err := out.Write(append(line, '\n')); err != nil {
			return stats, err
		}
		stats.Exported++
	}
	return stats, rows.Err()
}
