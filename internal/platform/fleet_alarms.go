package platform

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"iot/internal/contracts"
)

type FleetRule struct {
	ID           int64   `json:"id,omitempty"`
	ProductID    string  `json:"productId"`
	ModelVersion int     `json:"modelVersion"`
	Metric       string  `json:"metric"`
	Threshold    float64 `json:"threshold"`
	Direction    string  `json:"direction"`
	DurationSec  int     `json:"durationSeconds"`
}

func (s *PostgresStore) SaveFleetRule(ctx context.Context, tenant string, replacesID int64, rule FleetRule) error {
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
		if err := closeFleetAlarms(ctx, tx, tenant, "", replacesID, "rule_replaced"); err != nil {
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

const activeRuleSelect = `SELECT id,product_id,model_version,metric,threshold,direction,duration_seconds FROM fleet_rules WHERE tenant_id=$1 AND disabled_at IS NULL`

type RulePageFilter struct {
	AfterID      int64
	ProductID    string
	ModelVersion int
	Metric       string
}

func (s *PostgresStore) FleetRules(ctx context.Context, tenant string, filter RulePageFilter) ([]FleetRule, error) {
	query := activeRuleSelect + ` AND id>$2`
	args := []any{tenant, filter.AfterID}
	if filter.ProductID != "" {
		query += ` AND product_id=$3 AND model_version=$4 AND metric=$5`
		args = append(args, filter.ProductID, filter.ModelVersion, filter.Metric)
	}
	return scanFleetRules(s.db.QueryContext(ctx, query+` ORDER BY id LIMIT 51`, args...))
}

func scanFleetRules(rows *sql.Rows, err error) ([]FleetRule, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rules := []FleetRule{}
	for rows.Next() {
		var rule FleetRule
		if err := rows.Scan(&rule.ID, &rule.ProductID, &rule.ModelVersion, &rule.Metric, &rule.Threshold, &rule.Direction, &rule.DurationSec); err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, rows.Err()
}

func evaluateFleetSample(ctx context.Context, tx *sql.Tx, rec TelemetryRecord, product string, version int, measurements map[string]float64) error {
	rules, err := scanFleetRules(tx.QueryContext(ctx, activeRuleSelect+` AND product_id=$2 AND model_version=$3 AND created_at<=$4 ORDER BY id FOR SHARE`, rec.TenantID, product, version, rec.ReceivedAt))
	if err != nil {
		return err
	}
	for _, rule := range rules {
		// The periodic scan may not have reached this device before it reconnected.
		// Use the previous receipt and the rule/activation boundaries, then close
		// the alarm in this same transaction. An already open alarm is reused.
		if rule.Metric == "offline" {
			// Only offline rules need serialization before the first state row exists.
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text)::text,0))`, rec.TenantID, rec.DeviceID); err != nil {
				return err
			}
			var due time.Time
			err := tx.QueryRowContext(ctx, `SELECT `+offlineDueSQL+`
 FROM devices d LEFT JOIN device_state st USING(tenant_id,device_id)
 JOIN fleet_rules r ON r.id=$3 WHERE d.tenant_id=$1 AND d.device_id=$2`, rec.TenantID, rec.DeviceID, rule.ID).Scan(&due)
			if err != nil {
				return err
			}
			if !rec.ReceivedAt.Before(due) {
				if err := transitionFleetAlarm(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, due, nil, true); err != nil {
					return err
				}
			}
			if err := transitionFleetAlarm(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, rec.ReceivedAt, nil, false); err != nil {
				return err
			}
			continue
		}
		value, ok := measurements[rule.Metric]
		if !ok {
			continue
		}
		breach := rule.Direction == "above" && value > rule.Threshold || rule.Direction == "below" && value < rule.Threshold
		var since sql.NullTime
		err := tx.QueryRowContext(ctx, `INSERT INTO fleet_alarm_state(rule_id,tenant_id,device_id,since,last_sample)
			VALUES($1,$2,$3,CASE WHEN $5 THEN $4::timestamptz END,$4)
			ON CONFLICT(rule_id,device_id) DO UPDATE SET
			since=CASE WHEN $5 THEN CASE WHEN EXCLUDED.last_sample-fleet_alarm_state.last_sample > make_interval(secs=>$6) THEN EXCLUDED.last_sample ELSE COALESCE(fleet_alarm_state.since,EXCLUDED.last_sample) END END,
			last_sample=EXCLUDED.last_sample WHERE fleet_alarm_state.last_sample<EXCLUDED.last_sample RETURNING since`,
			rule.ID, rec.TenantID, rec.DeviceID, rec.ReceivedAt, breach, rule.DurationSec).Scan(&since)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if breach && rec.ReceivedAt.Sub(since.Time) < time.Duration(rule.DurationSec)*time.Second {
			continue
		}
		if err := transitionFleetAlarm(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, rec.ReceivedAt, &value, breach); err != nil {
			return err
		}
	}
	return nil
}

func transitionFleetAlarm(ctx context.Context, tx *sql.Tx, rule int64, tenant, device string, at time.Time, value *float64, open bool) error {
	write := `UPDATE fleet_alarms SET recovered_at=$4 WHERE rule_id=$1 AND tenant_id=$2 AND device_id=$3 AND recovered_at IS NULL AND retired_at IS NULL AND opened_at<=$4`
	event := "recovered"
	if open {
		write = `INSERT INTO fleet_alarms(rule_id,tenant_id,device_id,opened_at,observed_value) VALUES($1,$2,$3,$4,$5)
			ON CONFLICT(rule_id,device_id) WHERE recovered_at IS NULL AND retired_at IS NULL DO NOTHING`
		event = "opened"
	}
	_, err := tx.ExecContext(ctx, `WITH changed AS (`+write+` RETURNING id,tenant_id,device_id,rule_id)
		INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body)
		SELECT c.tenant_id,c.id,$6,jsonb_build_object('alarmId',c.id,'tenantId',c.tenant_id,'deviceId',c.device_id,
		'metric',r.metric,'productId',r.product_id,'value',$5::numeric,'at',$4::timestamptz)
		FROM changed c JOIN fleet_rules r ON r.id=c.rule_id`, rule, tenant, device, at, value, event)
	return err
}

func (s *PostgresStore) EvaluateFleetOffline(ctx context.Context, tenants []string) error {
	for range 10 {
		n, err := s.scanOfflineBatch(ctx, tenants)
		if err != nil || n < offlineBatchSize {
			return err
		}
	}
	return nil
}

const offlineBatchSize = 100

const offlineDueSQL = `GREATEST(st.last_seen_at,d.created_at,d.reactivated_at,r.created_at)+make_interval(secs=>r.duration_seconds)`
const pendingOfflineSQL = `FROM fleet_rules r JOIN devices d USING (tenant_id,product_id,model_version)
		LEFT JOIN device_state st USING(tenant_id,device_id)
		WHERE r.disabled_at IS NULL AND r.metric='offline' AND d.lifecycle='active' AND d.secret_hash<>''
		AND ` + offlineDueSQL + `<=now()
		AND NOT EXISTS(SELECT 1 FROM fleet_alarms a WHERE a.rule_id=r.id AND a.device_id=d.device_id AND a.recovered_at IS NULL AND a.retired_at IS NULL)`

func (s *PostgresStore) scanOfflineBatch(ctx context.Context, tenants []string) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT r.id,d.device_id
		`+pendingOfflineSQL+` AND (coalesce(cardinality($1::text[]),0)=0 OR d.tenant_id=ANY($1))
        ORDER BY d.tenant_id,d.device_id LIMIT $2 FOR UPDATE OF d SKIP LOCKED FOR SHARE OF r SKIP LOCKED`, tenants, offlineBatchSize)
	if err != nil {
		return 0, err
	}
	var rules []int64
	var devices []string
	for rows.Next() {
		var rule int64
		var device string
		if err := rows.Scan(&rule, &device); err != nil {
			rows.Close()
			return 0, err
		}
		rules = append(rules, rule)
		devices = append(devices, device)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(devices) == 0 {
		return 0, nil
	}
	// Recheck last_seen_at in a fresh snapshot after locking the device rows.
	// Persist all newly opened alarms and their notifications atomically.
	_, err = tx.ExecContext(ctx, `WITH changed AS (
 INSERT INTO fleet_alarms(rule_id,tenant_id,device_id,opened_at)
 SELECT r.id,d.tenant_id,d.device_id,due.at
 FROM unnest($1::bigint[],$2::text[]) AS batch(rule_id,device_id)
 JOIN fleet_rules r ON r.id=batch.rule_id
 JOIN devices d ON d.tenant_id=r.tenant_id AND d.device_id=batch.device_id
 LEFT JOIN device_state st ON st.tenant_id=d.tenant_id AND st.device_id=d.device_id
 CROSS JOIN LATERAL (SELECT `+offlineDueSQL+` AS at) due
 WHERE due.at<=now()
 ON CONFLICT(rule_id,device_id) WHERE recovered_at IS NULL AND retired_at IS NULL DO NOTHING
 RETURNING id,tenant_id,device_id,rule_id,opened_at)
 INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body)
 SELECT c.tenant_id,c.id,'opened',jsonb_build_object('alarmId',c.id,'tenantId',c.tenant_id,'deviceId',c.device_id,
 'metric',r.metric,'productId',r.product_id,'value',NULL,'at',c.opened_at)
 FROM changed c JOIN fleet_rules r ON r.id=c.rule_id`, rules, devices)
	if err != nil {
		return 0, err
	}
	return len(devices), tx.Commit()
}

type FleetAlarm struct {
	ID          int64      `json:"id"`
	DeviceID    string     `json:"deviceId"`
	Rule        FleetRule  `json:"rule"`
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

func closeFleetAlarms(ctx context.Context, tx *sql.Tx, tenant, device string, rule int64, reason string) error {
	_, err := tx.ExecContext(ctx, `WITH closed AS (
			UPDATE fleet_alarms SET retired_at=statement_timestamp()
			WHERE tenant_id=$1 AND ($2='' OR device_id=$2) AND ($3::bigint=0 OR rule_id=$3) AND recovered_at IS NULL AND retired_at IS NULL
			RETURNING id,tenant_id,device_id,rule_id,retired_at)
			INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body)
			SELECT c.tenant_id,c.id,CASE WHEN $4='rule_replaced' THEN 'rule_replaced' ELSE 'retired' END,jsonb_build_object('alarmId',c.id,'tenantId',c.tenant_id,'deviceId',c.device_id,
				'metric',r.metric,'productId',r.product_id,'at',c.retired_at,'reason',$4::text)
			FROM closed c JOIN fleet_rules r ON r.id=c.rule_id`, tenant, device, rule, reason)
	return err
}
