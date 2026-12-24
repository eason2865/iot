// Package application coordinates device changes under the device row lock.
package application

import (
	"context"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/productmodel"
)

type LifecycleTx interface {
	Apply(device.Change) error
	WithdrawOTA() error
	WithdrawAlarms(retired bool) error
	RevokeCommands() error
}

type AccessTx interface {
	LockAccess() (device.Binding, error)
	Model(device.Binding) (productmodel.Model, error)
	ActiveJob() (string, error)
	PendingCommands() (bool, error)
	SaveAccess(contracts.AccessProfile) error
}

// Within commits only when every step succeeds. Prepare credentials outside
// the transaction and always lock device, OTA, alarms and commands in order.
type Within[T any] func(context.Context, string, string, func(T) error) error

func Update[T LifecycleTx](ctx context.Context, within Within[T], tenant, id string, update device.Update) error {
	change, err := update.Prepare()
	if err != nil {
		return err
	}
	return within(ctx, tenant, id, func(tx T) error {
		if err := tx.Apply(change); err != nil {
			return err
		}
		if !change.Withdrawn() {
			return nil
		}
		if err := tx.WithdrawOTA(); err != nil {
			return err
		}
		if err := tx.WithdrawAlarms(change.Retires()); err != nil {
			return err
		}
		return tx.RevokeCommands()
	})
}

func Configure[T AccessTx](ctx context.Context, within Within[T], tenant, id string, p contracts.AccessProfile) error {
	if err := p.Validate(); err != nil {
		return contracts.ErrInvalidPayload
	}
	return within(ctx, tenant, id, func(tx T) error {
		binding, err := tx.LockAccess()
		if err != nil {
			return err
		}
		if err = binding.Check(p); err != nil {
			return err
		}
		if len(p.Registers) > 0 && binding.Version > 0 {
			model, err := tx.Model(binding)
			if err != nil {
				return err
			}
			for _, reg := range p.Registers {
				if _, ok := model.FindMetric(reg.Metric); !ok {
					return contracts.ErrInvalidPayload
				}
			}
		}
		if p.Protocol != contracts.ProtocolMQTT {
			job, err := tx.ActiveJob()
			if err != nil {
				return err
			}
			if job != "" {
				return device.ActiveOTAConflict(job)
			}
			pending, err := tx.PendingCommands()
			if err != nil {
				return err
			}
			if pending {
				return device.ErrPendingCommands
			}
		}
		return tx.SaveAccess(p)
	})
}
