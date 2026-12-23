package postgres

import (
	"context"
	"database/sql"

	"iot/internal/alarm"
)

const activeRuleSelect = `SELECT id,product_id,model_version,metric,threshold,direction,duration_seconds FROM fleet_rules WHERE tenant_id=$1 AND disabled_at IS NULL`

func ListRules(ctx context.Context, db *sql.DB, tenant string, filter alarm.RulePageFilter) ([]alarm.Rule, error) {
	query := activeRuleSelect + ` AND id>$2`
	args := []any{tenant, filter.AfterID}
	if filter.ProductID != "" {
		query += ` AND product_id=$3 AND model_version=$4 AND metric=$5`
		args = append(args, filter.ProductID, filter.ModelVersion, filter.Metric)
	}
	return scanRules(db.QueryContext(ctx, query+` ORDER BY id LIMIT 51`, args...))
}

func scanRules(rows *sql.Rows, err error) ([]alarm.Rule, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rules := []alarm.Rule{}
	for rows.Next() {
		var rule alarm.Rule
		if err := rows.Scan(&rule.ID, &rule.ProductID, &rule.ModelVersion, &rule.Metric, &rule.Threshold, &rule.Direction, &rule.DurationSec); err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, rows.Err()
}

// SaveRule retires exactly the revision selected by the operator. Keep timer
// cleanup, incident closure, notifications and publication in the same transaction.
func SaveRule(ctx context.Context, tx *sql.Tx, tenant string, replacesID int64, rule alarm.Rule) error {
	if replacesID != 0 {
		var id int64
		err := tx.QueryRowContext(ctx, `UPDATE fleet_rules SET disabled_at=statement_timestamp()
		WHERE tenant_id=$1 AND id=$2 AND product_id=$3 AND model_version=$4 AND metric=$5 AND disabled_at IS NULL
		RETURNING id`, tenant, replacesID, rule.ProductID, rule.ModelVersion, rule.Metric).Scan(&id)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM fleet_alarm_state WHERE tenant_id=$1 AND rule_id=$2`, tenant, id); err != nil {
			return err
		}
		if err = closeIncidents(ctx, tx, tenant, "", id, "rule_replaced"); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`, tenant, rule.ProductID, rule.ModelVersion, rule.Metric, rule.Threshold, rule.Direction, rule.DurationSec)
	return err
}
