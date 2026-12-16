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
	const query = `WITH counts AS (
 SELECT floor(extract(epoch FROM (minute_at - $2::timestamptz))/3600)::int AS bucket,samples
 FROM telemetry_minutes WHERE tenant_id=$1 AND minute_at >= $2 AND minute_at < $3
 AND minute_at + interval '1 minute' <= $3
 AND ($2=date_trunc('minute',$2::timestamptz,'UTC') OR mod(extract(epoch FROM (minute_at-date_trunc('minute',$2::timestamptz,'UTC')))::bigint,3600)<>0)
 UNION ALL
 SELECT floor(extract(epoch FROM (r.received_at - $2))/3600)::int,1
 FROM generate_series(0,24) edge
 CROSS JOIN LATERAL (
   SELECT received_at FROM telemetry_receipts WHERE tenant_id=$1
   AND received_at >= date_trunc('minute',$2::timestamptz,'UTC') + edge*interval '1 hour'
   AND received_at < date_trunc('minute',$2::timestamptz,'UTC') + edge*interval '1 hour'+interval '1 minute'
   OFFSET 0
 ) r
 WHERE $2 <> date_trunc('minute',$2::timestamptz,'UTC') AND r.received_at >=$2 AND r.received_at<$3
 ), hourly AS (SELECT bucket,sum(samples) AS n FROM counts GROUP BY bucket
 ), device_counts AS (SELECT count(*) AS devices FROM devices WHERE tenant_id=$1),
 command_counts AS (
 SELECT count(*) AS commands, count(*) FILTER (WHERE status IN ('timeout','failed','expired')) AS unsuccessful
 FROM commands WHERE tenant_id=$1 AND created_at >= $2 AND created_at < $3
 )
 SELECT devices,commands,unsuccessful,coalesce(hourly.n,0)::bigint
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
