package alarm

import (
	"iot/internal/contracts"
	"iot/internal/productmodel"
)

type Rule struct {
	ID           int64   `json:"id,omitempty,string"`
	ProductID    string  `json:"productId"`
	ModelVersion int     `json:"modelVersion"`
	Metric       string  `json:"metric"`
	Threshold    float64 `json:"threshold"`
	Direction    string  `json:"direction"`
	DurationSec  int     `json:"durationSeconds"`
}

func (r Rule) ValidDuration() bool { return r.DurationSec >= 1 && r.DurationSec <= 86400 }

// Bind validates a strict comparison against the same domain used at ingestion.
// It must succeed before retiring the previous rule or clearing any timers.
func (r Rule) Bind(model productmodel.Model) (Rule, error) {
	if model.Version < 1 || !r.ValidDuration() {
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

type RulePageFilter struct {
	AfterID      int64
	ProductID    string
	ModelVersion int
	Metric       string
}
