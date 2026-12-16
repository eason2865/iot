package platform

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// AttachHistory is called once at Core startup. Only the Worker owns schema creation.
func (s *PostgresStore) AttachHistory(w *TDengineWriter) { s.history = w }

// Never splice partial TDengine writes into live results. During backlog use the
// transactional source when it covers the window, otherwise signal incompleteness.
func (s *PostgresStore) historyReady(ctx context.Context, tenant, device string, from, to time.Time) (bool, error) {
	if s.history == nil {
		return false, nil
	}
	var pending bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND ts>=$3 AND ts<$4 AND NOT tdengine_written)`, tenant, device, from.UnixMilli(), to.UnixMilli()).Scan(&pending)
	return !pending, err
}

// Verify coverage after reading live rows. An eviction committed before our
// query snapshot is visible here too. Never serve an incomplete fallback.
func (s *PostgresStore) checkRawCoverage(ctx context.Context, tenant string, from, to time.Time, received bool) error {
	var archived bool
	var err error
	if received {
		err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_archives WHERE tenant_id=$1 AND first_at<$3 AND last_at>=$2)`, tenant, from, to).Scan(&archived)
	} else {
		err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_archives WHERE tenant_id=$1 AND first_event<$3 AND last_event>=$2)`, tenant, from.UnixMilli(), to.UnixMilli()).Scan(&archived)
	}
	if err != nil {
		return err
	}
	if archived {
		return fmt.Errorf("historical series requires archived samples")
	}
	return nil
}

func (w *TDengineWriter) pointSource(tenant, device string, from, to time.Time) string {
	return fmt.Sprintf("%s.%s_points WHERE tenant_id='%s' AND device_id='%s' AND ts >= %d AND ts < %d", w.database, w.table, escapeTD(tenant), escapeTD(device), from.UnixMilli(), to.UnixMilli())
}

func (w *TDengineWriter) series(ctx context.Context, tenant, device, metric string, from, to, known time.Time, width time.Duration) ([]FleetPoint, error) {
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
	out := []FleetPoint{}
	for rows.Next() {
		var n int64
		var p FleetPoint
		if err = rows.Scan(&n, &p.Value, &p.Count); err != nil {
			return nil, err
		}
		p.At = from.Add(time.Duration(n) * width).UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}

func (w *TDengineWriter) vehicle(ctx context.Context, tenant, device string, from, to time.Time, fields []string, visit func(VehicleSample)) error {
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
	var sample VehicleSample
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
			sample = VehicleSample{At: at.UTC()}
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
