package pgstore

import (
	"context"
	"database/sql"
	"errors"

	alarmpg "iot/internal/alarm/postgres"
	commandpg "iot/internal/command/postgres"
	"iot/internal/contracts"
	"iot/internal/device"
	deviceapp "iot/internal/device/application"
	devicepg "iot/internal/device/postgres"
	otapg "iot/internal/ota/postgres"
)

func (s *PostgresStore) ImportFleetDevices(ctx context.Context, tenant string, devices []device.Registration) error {
	return deviceapp.Import(ctx, s.withCatalog, tenant, devices)
}

func (s *PostgresStore) FleetDevice(ctx context.Context, tenant, id string) (device.Profile, error) {
	return devicepg.Profile(ctx, s.db, tenant, id)
}

func (s *PostgresStore) FleetDevices(ctx context.Context, tenant, site, product, after string) ([]device.Profile, error) {
	return devicepg.Profiles(ctx, s.db, tenant, site, product, after)
}

func (s *PostgresStore) UpdateFleetDevice(ctx context.Context, tenant, id string, update device.Update) error {
	return deviceapp.Update(ctx, s.withDevice, tenant, id, update)
}

type deviceTx struct {
	ctx        context.Context
	tx         *sql.Tx
	tenant, id string
}

func (s *PostgresStore) withDevice(ctx context.Context, tenant, id string, run func(deviceTx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := run(deviceTx{ctx, tx, tenant, id}); err != nil {
		return err
	}
	return tx.Commit()
}

func (t deviceTx) Apply(change device.Change) error {
	if err := devicepg.Apply(t.ctx, t.tx, t.tenant, t.id, change); err != nil {
		if errors.Is(err, device.ErrRevisionConflict) {
			return contracts.ErrConfigConflict
		}
		if errors.Is(err, sql.ErrNoRows) {
			return contracts.ErrNotFound
		}
		return err
	}
	return nil
}

func (t deviceTx) WithdrawOTA() error { return otapg.WithdrawDevice(t.ctx, t.tx, t.tenant, t.id) }
func (t deviceTx) WithdrawAlarms(retired bool) error {
	return alarmpg.WithdrawDevice(t.ctx, t.tx, t.tenant, t.id, retired)
}
func (t deviceTx) RevokeCommands() error { return commandpg.RevokeDevice(t.ctx, t.tx, t.tenant, t.id) }
