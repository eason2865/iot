package alarm

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"iot/internal/telemetry"
)

func (r Rule) breached(value float64) bool {
	return r.Direction == "above" && value > r.Threshold || r.Direction == "below" && value < r.Threshold
}

func (r Rule) sustained(since, at time.Time) bool {
	return at.Sub(since) >= time.Duration(r.DurationSec)*time.Second
}

func EvaluateSample(ctx context.Context, tx *sql.Tx, rec telemetry.Record, product string, version int, measurements map[string]float64) error {
	rules, err := scanRules(tx.QueryContext(ctx, activeRuleSelect+` AND product_id=$2 AND model_version=$3 AND created_at<=$4 ORDER BY id FOR SHARE`, rec.TenantID, product, version, rec.ReceivedAt))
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
				if err := transition(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, due, nil, true); err != nil {
					return err
				}
			}
			if err := transition(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, rec.ReceivedAt, nil, false); err != nil {
				return err
			}
			continue
		}
		value, ok := measurements[rule.Metric]
		if !ok {
			continue
		}
		breach := rule.breached(value)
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
		if breach && !rule.sustained(since.Time, rec.ReceivedAt) {
			continue
		}
		if err := transition(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, rec.ReceivedAt, &value, breach); err != nil {
			return err
		}
	}
	return nil
}

func transition(ctx context.Context, tx *sql.Tx, rule int64, tenant, device string, at time.Time, value *float64, open bool) error {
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

// WithdrawDevice runs under the lifecycle transaction's device lock. Threshold
// timers belong to one activation. Open incidents survive temporary withdrawal.
func WithdrawDevice(ctx context.Context, tx *sql.Tx, tenant, device string, retired bool) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM fleet_alarm_state WHERE tenant_id=$1 AND device_id=$2`, tenant, device); err != nil {
		return err
	}
	if retired {
		return Close(ctx, tx, tenant, device, 0, "device_retired")
	}
	return nil
}

func Close(ctx context.Context, tx *sql.Tx, tenant, device string, rule int64, reason string) error {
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
