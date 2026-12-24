package tdengine

import (
	"context"
	"fmt"
	"strings"
	"time"

	insight "iot/internal/insights/domain"
	"iot/internal/telemetry"
)

func (w *Writer) pointSource(tenant, device string, from, to time.Time) string {
	return fmt.Sprintf("%s.%s_points WHERE tenant_id='%s' AND device_id='%s' AND ts >= %d AND ts < %d", w.database, w.table, escapeTD(tenant), escapeTD(device), from.UnixMilli(), to.UnixMilli())
}

func (w *Writer) Series(ctx context.Context, tenant, device, metric string, from, to, known time.Time, width time.Duration) ([]telemetry.Point, error) {
	src := w.pointSource(tenant, device, from, to)
	if !known.IsZero() {
		src += fmt.Sprintf(" AND received_us<=%d AND ts<%d", known.UnixMicro(), known.UnixMilli())
	}
	q := fmt.Sprintf("SELECT CAST(floor((CAST(ts AS BIGINT)-%d)/%d) AS BIGINT) AS bucket_no, avg(reading), count(*) FROM %s AND metric='%s' GROUP BY bucket_no ORDER BY bucket_no", from.UnixMilli(), width.Milliseconds(), src, escapeTD(metric))
	rows, err := w.db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []telemetry.Point{}
	for rows.Next() {
		var n int64
		var p telemetry.Point
		if err = rows.Scan(&n, &p.Value, &p.Count); err != nil {
			return nil, err
		}
		p.At = from.Add(time.Duration(n) * width).UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}

func (w *Writer) Vehicle(ctx context.Context, tenant, device string, from, to time.Time, fields []string, visit func(insight.VehicleSample)) error {
	if len(fields) == 0 {
		return nil
	}
	quoted := make([]string, len(fields))
	for i, k := range fields {
		quoted[i] = "'" + escapeTD(k) + "'"
	}
	rows, err := w.db.QueryContext(ctx, "SELECT ts,metric,reading,received_us,receipt_id FROM "+w.pointSource(tenant, device, from, to)+" AND metric IN ("+strings.Join(quoted, ",")+") ORDER BY ts,received_us,receipt_id")
	if err != nil {
		return err
	}
	defer rows.Close()
	var sample insight.VehicleSample
	for rows.Next() {
		var at time.Time
		var metric string
		var value float64
		var us, id int64
		if err = rows.Scan(&at, &metric, &value, &us, &id); err != nil {
			return err
		}
		if !sample.At.Equal(at) {
			if !sample.At.IsZero() {
				visit(sample)
			}
			sample = insight.VehicleSample{At: at.UTC()}
		}
		switch metric {
		case "speedKmh":
			sample.Speed = &value
		case "odometerKm":
			sample.Odometer = &value
		case "tractionBatterySocPct":
			sample.SOC = &value
		case "fuelLevelPct":
			sample.Fuel = &value
		}
	}
	if err = rows.Err(); err == nil && !sample.At.IsZero() {
		visit(sample)
	}
	return err
}
