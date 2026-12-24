// Package application coordinates model binding and atomic rule replacement.
package application

import (
	"context"
	"errors"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/productmodel"
)

type Rules interface {
	Latest(context.Context, string, string) (productmodel.Model, error)
	ProductModel(context.Context, string, string, int) (productmodel.Model, error)
	Replace(context.Context, string, int64, alarm.Rule) error
}

// Bind the immutable model version before opening a write transaction.
// Invalid replacement requests must never close the previous alarm.
func SaveRule(ctx context.Context, store Rules, tenant string, replaces int64, rule alarm.Rule) error {
	if rule.ModelVersion < 0 || replaces < 0 || !rule.ValidDuration() {
		return contracts.ErrInvalidPayload
	}
	var model productmodel.Model
	var err error
	if rule.ModelVersion == 0 {
		model, err = store.Latest(ctx, tenant, rule.ProductID)
	} else {
		model, err = store.ProductModel(ctx, tenant, rule.ProductID, rule.ModelVersion)
	}
	if errors.Is(err, contracts.ErrNotFound) {
		return contracts.ErrInvalidPayload
	}
	if err != nil {
		return err
	}
	bound, err := rule.Bind(model)
	if err != nil {
		return err
	}
	return store.Replace(ctx, tenant, replaces, bound)
}
