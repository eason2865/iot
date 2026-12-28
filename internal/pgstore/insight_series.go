package pgstore

import (
	"context"
	"time"

	insight "iot/internal/insights/domain"
)

// InsightSeries uses event time for alignment and receipt time for point-in-time replay.
// Missing buckets stay nil, including on days when a meter was completely offline.
func (s *PostgresStore) InsightSeries(ctx context.Context, k insight.Key, from, to, known time.Time, step time.Duration) ([]*float64, error) {
	out := make([]*float64, int(to.Sub(from)/step))
	window := historyWindow{k.Tenant, k.Device, from, to, false}
	err := window.read(ctx, s, func() (bool, error) {
		points, err := s.history.Series(ctx, k.Tenant, k.Device, k.Metric, from, to, known, step)
		if err == nil {
			for _, p := range points {
				bucket := int(p.At.Sub(from) / step)
				if bucket >= 0 && bucket < len(out) {
					out[bucket] = &p.Value
				}
			}
		}
		return false, err
	}, func() error {
		rows, err := s.db.QueryContext(ctx, `SELECT (ts-$4::bigint)/$7::bigint,avg((payload->>$3)::double precision)
 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND ts >= $4 AND ts < $5 AND received_at <= $6 AND ts < $8
 AND jsonb_typeof(payload->$3)='number' GROUP BY 1`, k.Tenant, k.Device, k.Metric, from.UnixMilli(), to.UnixMilli(), known, step.Milliseconds(), known.UnixMilli())
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var bucket int
			var v float64
			if err := rows.Scan(&bucket, &v); err != nil {
				return err
			}
			out[bucket] = &v
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
