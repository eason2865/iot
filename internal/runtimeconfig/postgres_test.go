package runtimeconfig

import (
	"database/sql"
	"testing"
)

func TestPostgresBudget(t *testing.T) {
	db := new(sql.DB)
	t.Setenv("POSTGRES_MAX_OPEN_CONNS", "3")
	t.Setenv("POSTGRES_MAX_IDLE_CONNS", "")
	t.Setenv("POSTGRES_CONN_MAX_LIFETIME", "15m")
	if err := ConfigurePostgresPool(db, 10); err != nil || db.Stats().MaxOpenConnections != 3 {
		t.Fatalf("limit: %v %v", db.Stats(), err)
	}
	for key, value := range map[string]string{"POSTGRES_MAX_OPEN_CONNS": "0", "POSTGRES_MAX_IDLE_CONNS": "4", "POSTGRES_CONN_MAX_LIFETIME": "0s"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			if ConfigurePostgresPool(db, 10) == nil {
				t.Fatal("accepted invalid pool setting")
			}
		})
	}
}
