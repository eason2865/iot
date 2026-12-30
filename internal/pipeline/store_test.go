package pipeline

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"iot/internal/device"
	"iot/internal/pgstore"
	"iot/internal/pgtest"
)

type testStore struct {
	*pgstore.PostgresStore
	db *sql.DB
}

func isolatedPostgresStore(t testing.TB) *testStore { return storeWithAckTimeout(t, 5*time.Minute) }
func storeWithAckTimeout(t testing.TB, timeout time.Duration) *testStore {
	t.Helper()
	db := pgtest.Isolated(t).DB
	return &testStore{pgtest.Seed(t, pgstore.New(db, 5*time.Minute, timeout)), db}
}

func updateCurrentDevice(ctx context.Context, s *testStore, tenant, id string, update device.Update) error {
	d, err := s.FleetDevice(ctx, tenant, id)
	if err != nil {
		return err
	}
	update.Revision = d.Revision
	return s.UpdateFleetDevice(ctx, tenant, id, update)
}
