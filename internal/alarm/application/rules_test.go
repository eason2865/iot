package application

import (
	"context"
	"errors"
	"testing"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/productmodel"
)

type ruleCatalog struct {
	Rules
	replaced int64
	saved    alarm.Rule
}

func (c *ruleCatalog) Latest(context.Context, string, string) (productmodel.Model, error) {
	return productmodel.Model{ID: "meter", Version: 2, Metrics: []productmodel.Metric{{Key: "level", Min: 0, Max: 100}}}, nil
}
func (c *ruleCatalog) Replace(_ context.Context, _ string, id int64, rule alarm.Rule) error {
	c.replaced, c.saved = id, rule
	return nil
}

func TestInvalidReplacementNeverReachesWrite(t *testing.T) {
	catalog := new(ruleCatalog)
	rule := alarm.Rule{ProductID: "meter", Metric: "level", Direction: "above", Threshold: 100, DurationSec: 1}
	if err := SaveRule(t.Context(), catalog, "t", 42, rule); !errors.Is(err, contracts.ErrInvalidPayload) || catalog.replaced != 0 {
		t.Fatal(catalog, err)
	}
	rule.Threshold = 99
	if err := SaveRule(t.Context(), catalog, "t", 42, rule); err != nil || catalog.replaced != 42 || catalog.saved.ModelVersion != 2 {
		t.Fatal(catalog, err)
	}
}
