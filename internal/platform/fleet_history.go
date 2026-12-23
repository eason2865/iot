package platform

import (
	"context"
	"database/sql"
	"time"

	"iot/internal/contracts"
	"iot/internal/productmodel"
	telemetrypg "iot/internal/telemetry/postgres"
)

type FleetPoint struct {
	At    time.Time `json:"at"`
	Value float64   `json:"value"`
	Count int       `json:"samples"`
}

// The timestamp column stays bare in each range predicate, so PostgreSQL can
// use the device indexes for both clocks. Bounds are half-open [from, to).
func (s *PostgresStore) FleetHistory(ctx context.Context, tenant, device, metric string, from, to time.Time, received bool) ([]FleetPoint, productmodel.Metric, error) {
	var product string
	var version int
	err := s.db.QueryRowContext(ctx, `SELECT product_id,model_version FROM devices WHERE tenant_id=$1 AND device_id=$2`, tenant, device).Scan(&product, &version)
	if err == sql.ErrNoRows {
		return nil, productmodel.Metric{}, ErrNotFound
	}
	if err != nil {
		return nil, productmodel.Metric{}, err
	}
	model, err := lookupProductModel(ctx, s.db, tenant, product, version)
	if err != nil {
		return nil, productmodel.Metric{}, err
	}
	field, ok := model.FindMetric(metric)
	if !ok || !from.Before(to) || to.Sub(from) > 31*24*time.Hour {
		return nil, productmodel.Metric{}, contracts.ErrInvalidPayload
	}
	width := max(time.Minute, ((to.Sub(from)-1)/(240*time.Millisecond)+1)*time.Millisecond)

	// Round both endpoints up to the clock's representable precision. Rounding
	// down can include an earlier sample or exclude the final sample.
	start, end := ceilTime(from, time.Millisecond), ceilTime(to, time.Millisecond)
	if !received {
		ready, err := s.historyReady(ctx, tenant, device, start, end)
		if err != nil {
			return nil, field, err
		}
		if ready {
			pts, err := s.history.series(ctx, tenant, device, metric, start, end, time.Time{}, width)
			for i := range pts {
				pts[i].At = from.Add(pts[i].At.Sub(start)).UTC()
			}
			if err == nil {
				return pts, field, nil
			}
		}
	}
	var lower, upper any = start.UnixMilli(), end.UnixMilli()
	clock, stamp := "ts", "to_timestamp(ts::double precision / 1000)"
	if received {
		start, end = ceilTime(from, time.Microsecond), ceilTime(to, time.Microsecond)
		lower, upper = start, end
		clock, stamp = "received_at", "received_at"
	}
	rows, err := s.db.QueryContext(ctx, `SELECT date_bin($6::bigint * interval '1 millisecond', `+stamp+`, $7::timestamptz),
		AVG((payload->>$3)::numeric), COUNT(*) FROM telemetry_records
		WHERE tenant_id=$1 AND device_id=$2 AND `+clock+` >= $4 AND `+clock+` < $5
		AND (NOT $8::boolean OR NOT backfill) AND jsonb_typeof(payload->$3::text)='number' GROUP BY 1 ORDER BY 1`, tenant, device, metric, lower, upper, width.Milliseconds(), start, received)
	if err != nil {
		return nil, field, err
	}
	defer rows.Close()
	points := []FleetPoint{}
	for rows.Next() {
		var point FleetPoint
		if err := rows.Scan(&point.At, &point.Value, &point.Count); err != nil {
			return nil, field, err
		}
		point.At = from.Add(point.At.Sub(start)).UTC()
		points = append(points, point)
	}
	if err = rows.Err(); err != nil {
		return nil, field, err
	}
	if err = telemetrypg.CheckRawCoverage(ctx, s.db, tenant, device, start, end, received); err != nil {
		return nil, field, err
	}
	return points, field, nil
}

func ceilTime(t time.Time, precision time.Duration) time.Time {
	rounded := t.Truncate(precision)
	if rounded.Before(t) {
		return rounded.Add(precision)
	}
	return rounded
}
