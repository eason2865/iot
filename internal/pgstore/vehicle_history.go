package pgstore

import (
	"context"
	"time"

	insight "iot/internal/insights/domain"
	telemetrypg "iot/internal/telemetry/postgres"
)

func (s *PostgresStore) ReadVehicleSamples(ctx context.Context, tenant, device string, from, to time.Time, fields []string, visit func(insight.VehicleSample)) error {
	ready, err := s.historyReady(ctx, tenant, device, from, to)
	if err != nil {
		return err
	}
	if ready {
		started := false
		err = s.history.Vehicle(ctx, tenant, device, from, to, fields, func(v insight.VehicleSample) { started = true; visit(v) })
		if err == nil || started {
			return err
		}
	}
	// Extra JSONB numbers may exceed float8. Guard each conversion even when
	// the same payload also contains a requested measurement.
	rows, err := s.db.QueryContext(ctx, `SELECT ts,
 CASE WHEN 'speedKmh'=ANY($5::text[]) AND jsonb_typeof(payload->'speedKmh')='number' THEN (payload->>'speedKmh')::float8 END,
 CASE WHEN 'odometerKm'=ANY($5::text[]) AND jsonb_typeof(payload->'odometerKm')='number' THEN (payload->>'odometerKm')::float8 END,
 CASE WHEN 'tractionBatterySocPct'=ANY($5::text[]) AND jsonb_typeof(payload->'tractionBatterySocPct')='number' THEN (payload->>'tractionBatterySocPct')::float8 END,
 CASE WHEN 'fuelLevelPct'=ANY($5::text[]) AND jsonb_typeof(payload->'fuelLevelPct')='number' THEN (payload->>'fuelLevelPct')::float8 END
 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND ts >= $3 AND ts < $4
 AND payload ?| $5::text[]
 ORDER BY ts,received_at,id`, tenant, device, from.UnixMilli(), to.UnixMilli(), fields)
	if err != nil {
		return err
	}
	defer rows.Close()
	var sample insight.VehicleSample
	for rows.Next() {
		var ts int64
		var item insight.VehicleSample
		if err = rows.Scan(&ts, &item.Speed, &item.Odometer, &item.SOC, &item.Fuel); err != nil {
			return err
		}
		at := time.UnixMilli(ts).UTC()
		if !at.Equal(sample.At) {
			if !sample.At.IsZero() {
				visit(sample)
			}
			sample = insight.VehicleSample{At: at}
		}
		if item.Speed != nil {
			sample.Speed = item.Speed
		}
		if item.Odometer != nil {
			sample.Odometer = item.Odometer
		}
		if item.SOC != nil {
			sample.SOC = item.SOC
		}
		if item.Fuel != nil {
			sample.Fuel = item.Fuel
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if !sample.At.IsZero() {
		visit(sample)
	}
	return telemetrypg.CheckRawCoverage(ctx, s.db, tenant, device, from, to, false)
}
