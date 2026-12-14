// Package productmodel defines the measurements shared by fleet devices, storage and console APIs.
package productmodel

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"iot/internal/contracts"
)

type Metric struct {
	Key   string  `json:"key"`
	Label string  `json:"label"`
	Unit  string  `json:"unit"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
}

type Model struct {
	SupportsOTA bool                `json:"supportsOta"`
	ID          string              `json:"id"`
	Label       string              `json:"label"`
	Version     int                 `json:"version"`
	Metrics     []Metric            `json:"metrics"`
	Commands    []CommandDefinition `json:"commands,omitempty"`
}

func (model Model) FindMetric(key string) (Metric, bool) {
	for _, metric := range model.Metrics {
		if metric.Key == key {
			return metric, true
		}
	}
	return Metric{}, false
}

var ErrInvalidInput = errors.New("invalid product model input")

func (model Model) Measurements(payload json.RawMessage) (map[string]float64, error) {
	if model.Version == 0 {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, ErrInvalidInput
	}
	values := make(map[string]float64, len(model.Metrics))
	for _, metric := range model.Metrics {
		raw, exists := fields[metric.Key]
		if !exists {
			continue
		}
		var value *float64
		if err := json.Unmarshal(raw, &value); err != nil || value == nil || !metric.Contains(*value) || (*value == 0 && nonzeroMantissa(raw)) {
			return nil, fmt.Errorf("%w: %s", ErrInvalidInput, metric.Key)
		}
		values[metric.Key] = *value
	}
	return values, nil
}

// Go silently rounds tiny nonzero JSON numbers to zero. PostgreSQL later
// rejects the same JSONB value when reading it as double precision.
func nonzeroMantissa(raw []byte) bool {
	for _, c := range raw {
		if c == 'e' || c == 'E' {
			break
		}
		if c >= '1' && c <= '9' {
			return true
		}
	}
	return false
}

func (metric Metric) Contains(value float64) bool {
	return value >= metric.Min && value <= metric.Max
}

// Validate checks the immutable definition before publishing it.
func (model Model) Validate() error {
	if contracts.ValidateProductID(model.ID) != nil ||
		contracts.ValidateStorageField("label", model.Label, 96) != nil ||
		strings.TrimSpace(model.Label) != model.Label || model.Version < 1 || model.Version > math.MaxInt32 ||
		!validCommands(model.Commands) || len(model.Metrics) == 0 || len(model.Metrics) > 32 {
		return ErrInvalidInput
	}
	seen := make(map[string]bool, len(model.Metrics))
	for _, metric := range model.Metrics {
		if contracts.ValidateStorageField("metric", metric.Key, 64) != nil ||
			strings.TrimSpace(metric.Key) != metric.Key || metric.Key == "." || metric.Key == ".." || metric.Key == "offline" || seen[metric.Key] ||
			contracts.ValidateStorageField("label", metric.Label, 96) != nil ||
			strings.TrimSpace(metric.Label) != metric.Label ||
			(metric.Unit != "" && contracts.ValidateStorageField("unit", metric.Unit, 24) != nil) ||
			math.IsNaN(metric.Min) || math.IsNaN(metric.Max) || math.IsInf(metric.Min, 0) ||
			math.IsInf(metric.Max, 0) || metric.Min > metric.Max {
			return ErrInvalidInput
		}
		seen[metric.Key] = true
	}
	return nil
}
