package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"iot/internal/contracts"
	insight "iot/internal/insights/domain"
)

type Snapshots struct{ db *sql.DB }

func NewSnapshots(db *sql.DB) Snapshots { return Snapshots{db: db} }

func (s *Snapshots) InsightProfile(ctx context.Context, k insight.Key) (json.RawMessage, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, "SELECT settings FROM insight_profiles WHERE tenant_id=$1 AND device_id=$2 AND metric=$3", k.Tenant, k.Device, k.Metric).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func (s *Snapshots) SaveInsightProfile(ctx context.Context, k insight.Key, p insight.Profile) error {
	const query = `WITH changed AS (
 UPDATE insight_profiles SET revision=$4,settings=$5 WHERE tenant_id=$1 AND device_id=$2 AND metric=$3 AND revision=$4::integer-1 RETURNING 1
 ), added AS (INSERT INTO insight_profiles(tenant_id,device_id,metric,revision,settings)
 SELECT $1,$2,$3,$4,$5 WHERE $4::integer=1 ON CONFLICT DO NOTHING RETURNING 1)
 SELECT EXISTS(SELECT FROM changed UNION ALL SELECT FROM added)`
	var ok bool
	if err := s.db.QueryRowContext(ctx, query, k.Tenant, k.Device, k.Metric, p.Revision, string(p.Settings)).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return contracts.ErrConfigConflict
	}
	return nil
}

func (s *Snapshots) InsightRecent(ctx context.Context, k insight.Key) ([]insight.RunSummary, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id,target_date::text,created_at FROM insight_runs WHERE tenant_id=$1 AND device_id=$2 AND metric=$3 ORDER BY created_at DESC,id DESC LIMIT 30", k.Tenant, k.Device, k.Metric)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []insight.RunSummary
	for rows.Next() {
		var item insight.RunSummary
		if err := rows.Scan(&item.ID, &item.Date, &item.CreatedAt); err != nil {
			return nil, err
		}

		result = append(result, item)
	}
	return result, rows.Err()
}

func (s *Snapshots) InsightRun(ctx context.Context, k insight.Key, id string) (json.RawMessage, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, "SELECT snapshot FROM insight_runs WHERE tenant_id=$1 AND device_id=$2 AND metric=$3 AND id=$4", k.Tenant, k.Device, k.Metric, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func (s *Snapshots) SaveInsightRun(ctx context.Context, k insight.Key, run insight.Run) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO insight_runs(tenant_id,device_id,metric,id,target_date,created_at,snapshot) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, k.Tenant, k.Device, k.Metric, run.ID, run.Date, run.CreatedAt, string(run.Snapshot))
	return err
}

func (s *Snapshots) VehicleAlarmWindow(ctx context.Context, tenant, device string, from, to time.Time) ([]insight.VehicleAlarm, bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.metric,r.direction,r.threshold,a.opened_at,a.recovered_at,a.retired_at FROM fleet_alarms a JOIN fleet_rules r ON r.id=a.rule_id AND r.tenant_id=a.tenant_id
 WHERE a.tenant_id=$1 AND a.device_id=$2 AND a.opened_at<$4 AND (a.recovered_at IS NULL OR a.recovered_at>$3) AND (a.retired_at IS NULL OR a.retired_at>$3)
 ORDER BY a.opened_at DESC,a.id DESC LIMIT 51`, tenant, device, from, to)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var events []insight.VehicleAlarm
	for rows.Next() {
		var e insight.VehicleAlarm
		if err := rows.Scan(&e.Metric, &e.Direction, &e.Threshold, &e.Opened, &e.Recovered, &e.Closed); err != nil {
			return nil, false, err
		}
		events = append(events, e)
	}
	return events[:min(len(events), 50)], len(events) > 50, rows.Err()
}
