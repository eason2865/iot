package postgres

import (
	"context"
	"database/sql"
	"time"

	"iot/internal/alarm"
	"iot/internal/telemetry"
)

func EvaluateOffline(ctx context.Context, db *sql.DB, tenants []string) error {
	for range 10 {
		n, err := scanOfflineBatch(ctx, db, tenants)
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

// Serialize receipts before the first device_state row exists. The device
// lock also excludes the scanner until the receipt and events commit.
func reconcileOffline(ctx context.Context, tx *sql.Tx, rec telemetry.Record, rule alarm.Rule) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text)::text,0))`, rec.TenantID, rec.DeviceID); err != nil {
		return err
	}
	var due time.Time
	var fresh bool
	err := tx.QueryRowContext(ctx, `SELECT `+offlineDueSQL+`,
		$4::timestamptz+make_interval(secs=>r.duration_seconds)>statement_timestamp()
		AND (st.last_seen_at IS NULL OR st.last_seen_at<$4)
		FROM devices d LEFT JOIN device_state st USING(tenant_id,device_id)
		JOIN fleet_rules r ON r.id=$3 WHERE d.tenant_id=$1 AND d.device_id=$2`, rec.TenantID, rec.DeviceID, rule.ID, rec.ReceivedAt).Scan(&due, &fresh)
	if err != nil {
		return err
	}
	if !rec.ReceivedAt.Before(due) {
		// Account for a complete outage between scans.
		if err := transition(ctx, tx, rule.ID, rec.TenantID, rec.DeviceID, due, nil, true); err != nil {
			return err
		}
	}
	// If a scan overtook a still-current receipt, correct the incident at
	// processing time. Never backdate recovery to before the alarm opened.
	_, err = tx.ExecContext(ctx, `WITH changed AS (
		UPDATE fleet_alarms SET recovered_at=CASE WHEN opened_at>$4 THEN statement_timestamp() ELSE $4 END
		WHERE rule_id=$1 AND tenant_id=$2 AND device_id=$3 AND recovered_at IS NULL AND retired_at IS NULL
		AND (opened_at<=$4 OR $5) RETURNING id,tenant_id,device_id,rule_id,opened_at,recovered_at)
		INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body)
		SELECT c.tenant_id,c.id,'recovered',jsonb_build_object('alarmId',c.id,'tenantId',c.tenant_id,'deviceId',c.device_id,
		'metric',r.metric,'productId',r.product_id,'value',NULL,'at',c.recovered_at)
		|| CASE WHEN c.opened_at>$4 THEN jsonb_build_object('reason','delayed_telemetry') ELSE '{}'::jsonb END
		FROM changed c JOIN fleet_rules r ON r.id=c.rule_id`, rule.ID, rec.TenantID, rec.DeviceID, rec.ReceivedAt, fresh)
	return err
}

func scanOfflineBatch(ctx context.Context, db *sql.DB, tenants []string) (int, error) {
	tx, err := db.BeginTx(ctx, nil)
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

// OfflineBacklogSQL shares the same eligibility criteria as the scanner.
const OfflineBacklogSQL = `SELECT 'offline',count(*),greatest(0,extract(epoch from now()-min(` + offlineDueSQL + `))) ` + pendingOfflineSQL
