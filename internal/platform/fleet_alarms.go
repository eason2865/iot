package platform

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"iot/internal/alarm"

	"iot/internal/contracts"
)

func (s *PostgresStore) SaveFleetRule(ctx context.Context, tenant string, replacesID int64, rule alarm.Rule) error {
	version := rule.ModelVersion
	if version < 0 || replacesID < 0 {
		return contracts.ErrInvalidPayload
	}
	if version == 0 {
		version = -1
	}
	model, err := lookupProductModel(ctx, s.db, tenant, rule.ProductID, version)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.ErrInvalidPayload
	}
	if err != nil {
		return err
	}
	field, ok := model.FindMetric(rule.Metric)
	if rule.Metric == "offline" {
		ok = model.Version > 0
		rule.Direction, rule.Threshold = "above", 0
	}
	if !ok || rule.DurationSec < 1 || rule.DurationSec > 86400 ||
		!field.Contains(rule.Threshold) || (rule.Direction != "above" && rule.Direction != "below") {
		return contracts.ErrInvalidPayload
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if replacesID != 0 {
		res, err := tx.ExecContext(ctx, `UPDATE fleet_rules SET disabled_at=statement_timestamp() WHERE tenant_id=$1 AND id=$2 AND product_id=$3 AND model_version=$4 AND metric=$5 AND disabled_at IS NULL`, tenant, replacesID, rule.ProductID, model.Version, rule.Metric)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrConfigConflict
		}
		if err := alarm.Close(ctx, tx, tenant, "", replacesID, "rule_replaced"); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		tenant, rule.ProductID, model.Version, rule.Metric, rule.Threshold, rule.Direction, rule.DurationSec)
	if err != nil {
		return translateSQLError(err, "fleet rule")
	}
	return tx.Commit()
}

func (s *PostgresStore) FleetRules(ctx context.Context, tenant string, filter alarm.RulePageFilter) ([]alarm.Rule, error) {
	return alarm.ListRules(ctx, s.db, tenant, filter)
}

func (s *PostgresStore) EvaluateFleetOffline(ctx context.Context, tenants []string) error {
	return alarm.EvaluateOffline(ctx, s.db, tenants)
}

type FleetAlarm struct {
	ID          int64      `json:"id"`
	DeviceID    string     `json:"deviceId"`
	Rule        alarm.Rule `json:"rule"`
	Opened      time.Time  `json:"openedAt"`
	Value       *float64   `json:"value,omitempty"`
	Confirmed   *time.Time `json:"confirmedAt,omitempty"`
	ConfirmedBy string     `json:"confirmedBy,omitempty"`
	Note        string     `json:"note,omitempty"`
	Recovered   *time.Time `json:"recoveredAt,omitempty"`
	Retired     *time.Time `json:"retiredAt,omitempty"`
}

func (s *PostgresStore) FleetAlarms(ctx context.Context, tenant string, id, before int64) ([]FleetAlarm, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT a.id,a.device_id,r.id,r.product_id,r.model_version,r.metric,r.threshold,r.direction,r.duration_seconds,
		a.opened_at,a.observed_value,a.confirmed_at,COALESCE(a.confirmed_by,''),COALESCE(a.resolution_note,''),a.recovered_at,a.retired_at
		FROM fleet_alarms a JOIN fleet_rules r ON r.id=a.rule_id WHERE a.tenant_id=$1 AND ($2=0 OR a.id=$2)
		AND ($3=0 OR a.id<$3) ORDER BY a.id DESC LIMIT 51`, tenant, id, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []FleetAlarm{}
	for rows.Next() {
		var a FleetAlarm
		if err := rows.Scan(&a.ID, &a.DeviceID, &a.Rule.ID, &a.Rule.ProductID, &a.Rule.ModelVersion, &a.Rule.Metric, &a.Rule.Threshold, &a.Rule.Direction, &a.Rule.DurationSec, &a.Opened, &a.Value, &a.Confirmed, &a.ConfirmedBy, &a.Note, &a.Recovered, &a.Retired); err != nil {
			return nil, err
		}
		result = append(result, a)
	}
	return result, rows.Err()
}

func (s *PostgresStore) ConfirmFleetAlarm(ctx context.Context, tenant string, id int64, actor, note string) error {
	if len(note) > 1200 {
		return contracts.ErrInvalidPayload
	}
	res, err := s.db.ExecContext(ctx, `UPDATE fleet_alarms SET confirmed_at=now(),confirmed_by=$3,resolution_note=$4 WHERE tenant_id=$1 AND id=$2 AND confirmed_at IS NULL`, tenant, id, actor, note)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return ErrConfigConflict
	}
	return err
}
