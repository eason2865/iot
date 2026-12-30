package pgtest

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"iot/db"
)

func TestInitCoversAllServices(t *testing.T) {
	f := Isolated(t)
	for _, table := range []string{
		"devices", "commands", "telemetry_records", "fleet_rules", "insight_profiles", "ota_targets",
		"console_accounts", "console_roles", "console_oidc_identities", "console_audit", "console_dlq_replays", "ops_alert_jobs",
	} {
		if _, err := f.DB.Exec("SELECT 1 FROM " + table + " LIMIT 0"); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := f.DB.QueryRow("SELECT count(*) FROM pg_inherits WHERE inhparent='telemetry_records'::regclass").Scan(&n); err != nil || n != 6 {
		t.Fatalf("expected five months and overflow, got %d: %v", n, err)
	}
}

func TestInitConflictRollsBackAllServices(t *testing.T) {
	f := empty(t)
	conn, err := f.DB.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// A conflict in the last section must leave both earlier sections untouched.
	if _, err := conn.ExecContext(t.Context(), "CREATE TABLE ops_alert_jobs (sentinel integer)"); err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(t.Context(), dbinit.SQL)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42P07" {
		t.Fatalf("expected duplicate table, got %v", err)
	}
	if _, err := conn.ExecContext(t.Context(), "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	var untouched bool
	if err := conn.QueryRowContext(t.Context(), "SELECT to_regclass('tenants') IS NULL AND to_regclass('console_accounts') IS NULL AND NOT EXISTS (SELECT sentinel FROM ops_alert_jobs)").Scan(&untouched); err != nil || !untouched {
		t.Fatalf("init left a partial schema: %v", err)
	}
}

func TestInitSeparatesRuntimeRoles(t *testing.T) {
	f := empty(t)
	conn, err := f.DB.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	roles := []string{"app", "console", "agent"}
	for _, kind := range roles {
		role := f.Schema + "_" + kind
		if _, err := conn.ExecContext(t.Context(), "CREATE ROLE "+role); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := f.DB.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
				t.Error(err)
			}
		})
		if _, err := conn.ExecContext(t.Context(), "SELECT set_config($1,$2,false)", "iot."+kind+"_role", role); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.ExecContext(t.Context(), dbinit.SQL); err != nil {
		t.Fatal(err)
	}
	for i, kind := range roles {
		role := f.Schema + "_" + kind
		for j, table := range []string{"devices", "console_roles", "ops_alert_jobs"} {
			var ok bool
			if err := conn.QueryRowContext(t.Context(), "SELECT has_table_privilege($1, $2, 'SELECT')", role, table).Scan(&ok); err != nil || ok != (i == j) {
				t.Fatalf("%s SELECT %s=%t: %v", kind, table, ok, err)
			}
		}
	}
	var audit bool
	if err := conn.QueryRowContext(t.Context(), `SELECT has_column_privilege($1,'console_audit','finished_at','UPDATE')
		AND NOT has_column_privilege($1,'console_audit','actor','UPDATE')
		AND has_sequence_privilege($1,'console_role_revision_seq','USAGE')`, f.Schema+"_console").Scan(&audit); err != nil || !audit {
		t.Fatalf("invalid console grants: %v", err)
	}
}
