package pgtest

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"iot/internal/device"
)

// Every test owns a schema; the application database and running workers are untouched.
func Isolated(t testing.TB) *sql.DB {
	t.Helper()
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_POSTGRES_TEST_DSN to run PostgreSQL regressions")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*cfg)
	schema := fmt.Sprintf("regression_%d", time.Now().UnixNano())
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec("DROP SCHEMA " + schema + " CASCADE"); _ = admin.Close() })
	cfg.RuntimeParams["search_path"] = schema
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func Seed[T interface {
	MigrateSchema(context.Context) error
	CreateTenantContext(context.Context, device.Tenant) (device.Tenant, error)
	CreateDeviceContext(context.Context, device.Device) (device.Device, error)
}](t testing.TB, s T) T {
	t.Helper()
	if err := s.MigrateSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateTenantContext(t.Context(), device.Tenant{ID: "t", Name: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateDeviceContext(t.Context(), device.Device{TenantID: "t", DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	return s
}
