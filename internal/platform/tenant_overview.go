package platform

import (
	"context"
	"time"
)

type TenantOverview struct {
	DeviceCount          int64     `json:"deviceCount"`
	CommandCount         int64     `json:"commandCount"`
	UnsuccessfulCommands int64     `json:"unsuccessfulCommands"`
	HourlyTelemetry      []int64   `json:"hourlyTelemetry"`
	WindowStart          time.Time `json:"windowStart"`
}

// All counters share a snapshot. The final time boundary is exclusive.
func (s *PostgresStore) TenantOverview(ctx context.Context, tenant string, start time.Time) (TenantOverview, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	const query = `WITH hourly AS (
 SELECT floor(extract(epoch FROM (received_at - $2::timestamptz))/3600)::int AS bucket, count(*) AS n
 FROM telemetry_records WHERE tenant_id=$1 AND received_at >= $2 AND received_at < $3 GROUP BY 1
 ), device_counts AS (SELECT count(*) AS devices FROM devices WHERE tenant_id=$1),
 command_counts AS (
 SELECT count(*) AS commands, count(*) FILTER (WHERE status IN ('timeout','failed','expired')) AS unsuccessful
 FROM commands WHERE tenant_id=$1 AND created_at >= $2 AND created_at < $3
 )
 SELECT devices,commands,unsuccessful,coalesce(hourly.n,0)
 FROM generate_series(0,23) AS buckets(bucket) LEFT JOIN hourly USING(bucket)
 CROSS JOIN device_counts CROSS JOIN command_counts ORDER BY bucket`
	rows, err := s.db.QueryContext(ctx, query, tenant, start, start.Add(24*time.Hour))
	if err != nil {
		return TenantOverview{}, err
	}
	defer rows.Close()
	o := TenantOverview{WindowStart: start, HourlyTelemetry: make([]int64, 0, 24)}
	for rows.Next() {
		var count int64
		if err := rows.Scan(&o.DeviceCount, &o.CommandCount, &o.UnsuccessfulCommands, &count); err != nil {
			return TenantOverview{}, err
		}
		o.HourlyTelemetry = append(o.HourlyTelemetry, count)
	}
	return o, rows.Err()
}
