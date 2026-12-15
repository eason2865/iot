package alarm

import (
	"context"
	"database/sql"

	"iot/internal/contracts"
	"iot/internal/productmodel"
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

// Bind validates a strict comparison against the same domain used at ingestion.
// It must succeed before retiring the previous rule or clearing any timers.
func (r Rule) Bind(model productmodel.Model) (Rule, error) {
	if model.Version < 1 || r.DurationSec < 1 || r.DurationSec > 86400 {
		return Rule{}, contracts.ErrInvalidPayload
	}
	r.ModelVersion = model.Version
	if r.Metric == "offline" {
		r.Direction, r.Threshold = "above", 0
		return r, nil
	}
	field, ok := model.FindMetric(r.Metric)
	if !ok || !field.Contains(r.Threshold) ||
		!(r.Direction == "above" && r.Threshold < field.Max || r.Direction == "below" && r.Threshold > field.Min) {
		return Rule{}, contracts.ErrInvalidPayload
	}
	return r, nil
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

// SaveRule retires exactly the revision selected by the operator. Keep timer
// cleanup, incident closure, notifications and publication in the same transaction.
func SaveRule(ctx context.Context, tx *sql.Tx, tenant string, replacesID int64, rule Rule) error {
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
