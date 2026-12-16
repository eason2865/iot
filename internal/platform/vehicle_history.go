package platform

import (
	"context"
	"time"

	"iot/internal/telemetry"
	pb "iot/proto/core/v1"
)

// VehicleSample combines partial messages with the same event timestamp. A later
// received value of the same metric wins; absent fields never erase a reading.
type VehicleSample struct {
	At                         time.Time
	Speed, Odometer, SOC, Fuel *float64
}

func (s *PostgresStore) ReadVehicleSamples(ctx context.Context, tenant, device string, from, to time.Time, fields []string, visit func(VehicleSample)) error {
	ready, err := s.historyReady(ctx, tenant, device, from, to)
	if err != nil {
		return err
	}
	if ready {
		started := false
		err = s.history.vehicle(ctx, tenant, device, from, to, fields, func(v VehicleSample) { started = true; visit(v) })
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
	var sample VehicleSample
	for rows.Next() {
		var ts int64
		var item VehicleSample
		if err = rows.Scan(&ts, &item.Speed, &item.Odometer, &item.SOC, &item.Fuel); err != nil {
			return err
		}
		at := time.UnixMilli(ts).UTC()
		if !at.Equal(sample.At) {
			if !sample.At.IsZero() {
				visit(sample)
			}
			sample = VehicleSample{At: at}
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
	return telemetry.CheckRawCoverage(ctx, s.db, tenant, device, from, to, false)
}

func (s *PostgresStore) VehicleAlarmWindow(ctx context.Context, tenant, device string, from, to time.Time) ([]*pb.VehicleAlarmEvent, bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.metric,r.direction,r.threshold,a.opened_at,a.recovered_at,a.retired_at FROM fleet_alarms a JOIN fleet_rules r ON r.id=a.rule_id AND r.tenant_id=a.tenant_id
 WHERE a.tenant_id=$1 AND a.device_id=$2 AND a.opened_at<$4 AND (a.recovered_at IS NULL OR a.recovered_at>$3) AND (a.retired_at IS NULL OR a.retired_at>$3)
 ORDER BY a.opened_at DESC,a.id DESC LIMIT 51`, tenant, device, from, to)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var events []*pb.VehicleAlarmEvent
	for rows.Next() {
		e := new(pb.VehicleAlarmEvent)
		var opened time.Time
		var recovered, retired *time.Time
		if err := rows.Scan(&e.Metric, &e.Direction, &e.Threshold, &opened, &recovered, &retired); err != nil {
			return nil, false, err
		}
		e.Opened = opened.UTC().Format(time.RFC3339Nano)
		if recovered != nil {
			e.Recovered = recovered.UTC().Format(time.RFC3339Nano)
		}
		if retired != nil {
			e.Retired = retired.UTC().Format(time.RFC3339Nano)
		}
		events = append(events, e)
	}
	return events[:min(len(events), 50)], len(events) > 50, rows.Err()
}
