package alarm

import (
	"context"
	"database/sql"
)

type Rule struct {
	ID           int64   `json:"id,omitempty"`
	ProductID    string  `json:"productId"`
	ModelVersion int     `json:"modelVersion"`
	Metric       string  `json:"metric"`
	Threshold    float64 `json:"threshold"`
	Direction    string  `json:"direction"`
	DurationSec  int     `json:"durationSeconds"`
}

const activeRuleSelect = `SELECT id,product_id,model_version,metric,threshold,direction,duration_seconds FROM fleet_rules WHERE tenant_id=$1 AND disabled_at IS NULL`

type RulePageFilter struct {
	AfterID      int64
	ProductID    string
	ModelVersion int
	Metric       string
}

func ListRules(ctx context.Context, db *sql.DB, tenant string, filter RulePageFilter) ([]Rule, error) {
	query := activeRuleSelect + ` AND id>$2`
	args := []any{tenant, filter.AfterID}
	if filter.ProductID != "" {
		query += ` AND product_id=$3 AND model_version=$4 AND metric=$5`
		args = append(args, filter.ProductID, filter.ModelVersion, filter.Metric)
	}
	return scanRules(db.QueryContext(ctx, query+` ORDER BY id LIMIT 51`, args...))
}

func scanRules(rows *sql.Rows, err error) ([]Rule, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rules := []Rule{}
	for rows.Next() {
		var rule Rule
		if err := rows.Scan(&rule.ID, &rule.ProductID, &rule.ModelVersion, &rule.Metric, &rule.Threshold, &rule.Direction, &rule.DurationSec); err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, rows.Err()
}
