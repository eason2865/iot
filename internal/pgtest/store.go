package pgtest

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"iot/db"
	"iot/internal/device"
)

// Database exposes the same isolated schema to SQL and DSN-based clients.
type Database struct {
	DB     *sql.DB
	DSN    string
	Schema string
}

// Isolated installs the deployment SQL once, before creating any test fixtures.
func Isolated(t testing.TB) Database {
	t.Helper()
	fixture := empty(t)
	if _, err := fixture.DB.ExecContext(t.Context(), dbinit.SQL); err != nil {
		t.Fatalf("initialize test schema: %v", err)
	}
	return fixture
}

func empty(t testing.TB) Database {
	t.Helper()
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_POSTGRES_TEST_DSN to run PostgreSQL regressions")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("IOT_POSTGRES_TEST_DSN must be a PostgreSQL URL")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	schema := fmt.Sprintf("regression_%d", time.Now().UnixNano())
	if _, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})
	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return Database{DB: db, DSN: u.String(), Schema: schema}
}

func Seed[T interface {
	CreateTenantContext(context.Context, device.Tenant) (device.Tenant, error)
	CreateDeviceContext(context.Context, device.Device) (device.Device, error)
}](t testing.TB, s T) T {
	t.Helper()
	if _, err := s.CreateTenantContext(t.Context(), device.Tenant{ID: "t", Name: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateDeviceContext(t.Context(), device.Device{TenantID: "t", DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	return s
}
