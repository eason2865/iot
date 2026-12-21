package runtimeconfig

import (
	"database/sql"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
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

func TestPostgresBurstReuse(t *testing.T) {
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("requires test PostgreSQL")
	}
	t.Setenv("POSTGRES_MAX_OPEN_CONNS", "10")
	for idle, want := range map[string]int{"": 10, "2": 2, "0": 0} {
		t.Run("idle="+idle, func(t *testing.T) {
			t.Setenv("POSTGRES_MAX_IDLE_CONNS", idle)
			db, err := sql.Open("pgx", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := ConfigurePostgresPool(db, 10); err != nil {
				t.Fatal(err)
			}
			var burst []*sql.Conn
			for range 10 {
				conn, err := db.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				burst = append(burst, conn)
			}
			for _, conn := range burst {
				conn.Close()
			}
			if got := db.Stats().Idle; got != want {
				t.Fatalf("idle=%d want %d", got, want)
			}
		})
	}
}
