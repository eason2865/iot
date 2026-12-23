package platform

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	alarmpg "iot/internal/alarm/postgres"
	commandpg "iot/internal/command/postgres"
	"iot/internal/contracts"
	"iot/internal/device"
	devicepg "iot/internal/device/postgres"
	"iot/internal/ota"
)

type FleetRegistration struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	SiteID    string `json:"siteId"`
	Secret    string `json:"secret"`
}

func (s *PostgresStore) ImportFleetDevices(ctx context.Context, tenant string, devices []FleetRegistration) error {
	if len(devices) == 0 || len(devices) > 20 {
		return contracts.ErrInvalidPayload
	}
	// Every concurrent batch acquires unique-index locks in device order.
	devices = slices.Clone(devices)
	slices.SortFunc(devices, func(a, b FleetRegistration) int { return strings.Compare(a.DeviceID, b.DeviceID) })
	hashes := make([]string, len(devices))
	seen := make(map[string]bool, len(devices))
	for i, row := range devices {
		if !contracts.IsValidTopicPart(row.DeviceID) || !contracts.IsValidTopicPart(row.SiteID) || seen[row.DeviceID] {
			return contracts.ErrInvalidPayload
		}
		if contracts.ValidateProductID(row.ProductID) != nil {
			return contracts.ErrInvalidPayload
		}
		hash, err := device.HashSecret(row.Secret)
		if err != nil {
			return contracts.ErrInvalidPayload
		}
		seen[row.DeviceID], hashes[i] = true, hash
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Keep the batch on one catalog revision while a publisher may add versions.
	var tenantID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tenants WHERE id=$1 FOR SHARE`, tenant).Scan(&tenantID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	for i, row := range devices {
		d := Device{TenantID: tenant, DeviceID: row.DeviceID, ProductID: row.ProductID}
		if _, err := insertDevice(ctx, tx, d, row.SiteID, hashes[i]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *PostgresStore) FleetDevice(ctx context.Context, tenant, id string) (device.Profile, error) {
	return devicepg.Profile(ctx, s.db, tenant, id)
}

func (s *PostgresStore) FleetDevices(ctx context.Context, tenant, site, product, after string) ([]device.Profile, error) {
	return devicepg.Profiles(ctx, s.db, tenant, site, product, after)
}

func (s *PostgresStore) UpdateFleetDevice(ctx context.Context, tenant, id string, update device.Update) error {
	change, err := update.Prepare()
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := devicepg.Apply(ctx, tx, tenant, id, change); err != nil {
		if errors.Is(err, device.ErrRevisionConflict) {
			return ErrConfigConflict
		}
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if change.Withdrawn() {
		if err := ota.WithdrawDevice(ctx, tx, tenant, id); err != nil {
			return err
		}
		if err := alarmpg.WithdrawDevice(ctx, tx, tenant, id, change.Lifecycle == "retired"); err != nil {
			return err
		}
		if err := commandpg.RevokeDevice(ctx, tx, tenant, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func ValidFleetFilter(filter string) bool {
	return filter == "" || contracts.IsValidTopicPart(filter)
}
