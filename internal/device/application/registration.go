package application

import (
	"context"
	"time"

	"iot/internal/contracts"
	"iot/internal/device"
)

// RegistrationTx binds a device and its initial offline state to one catalog revision.
type RegistrationTx interface {
	ModelVersion(product string) (int, error)
	InsertDevice(device.PreparedRegistration, int) (time.Time, error)
	InitializeOffline(id string) error
}

type WithinCatalog func(context.Context, string, func(RegistrationTx) error) error

func Register(ctx context.Context, within WithinCatalog, d device.Device) (device.Device, error) {
	if !contracts.IsValidTenantID(d.TenantID) {
		return device.Device{}, contracts.ErrInvalidTopicPart
	}
	row, err := (device.Registration{DeviceID: d.DeviceID, ProductID: d.ProductID, Secret: d.Secret}).Prepare()
	if err != nil {
		return device.Device{}, err
	}
	err = within(ctx, d.TenantID, func(tx RegistrationTx) error {
		created, err := register(tx, row)
		d.CreatedAt = created
		return err
	})
	if err != nil {
		return device.Device{}, err
	}
	d.Secret = ""
	return d, nil
}

func Import(ctx context.Context, within WithinCatalog, tenant string, devices []device.Registration) error {
	batch, err := device.PrepareBatch(devices)
	if err != nil {
		return err
	}
	return within(ctx, tenant, func(tx RegistrationTx) error {
		for _, row := range batch {
			if _, err := register(tx, row); err != nil {
				return err
			}
		}
		return nil
	})
}

func register(tx RegistrationTx, row device.PreparedRegistration) (time.Time, error) {
	version, err := tx.ModelVersion(row.ProductID)
	if err != nil {
		return time.Time{}, err
	}
	created, err := tx.InsertDevice(row, version)
	if err != nil {
		return time.Time{}, err
	}
	return created, tx.InitializeOffline(row.DeviceID)
}
