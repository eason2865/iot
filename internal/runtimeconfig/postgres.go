package runtimeconfig

import (
	"database/sql"
	"fmt"
	"strconv"
	"time"
)

// ConfigurePostgresPool rejects an invalid budget instead of silently allowing
// unbounded connections (database/sql treats a zero open limit as unlimited).
func ConfigurePostgresPool(db *sql.DB, defaultOpen int) error {
	open, err := strconv.Atoi(EnvOrDefault("POSTGRES_MAX_OPEN_CONNS", strconv.Itoa(defaultOpen)))
	if err != nil || open < 1 {
		return fmt.Errorf("POSTGRES_MAX_OPEN_CONNS must be positive")
	}
	idle, err := strconv.Atoi(EnvOrDefault("POSTGRES_MAX_IDLE_CONNS", strconv.Itoa(min(10, open))))
	if err != nil || idle < 0 || idle > open {
		return fmt.Errorf("POSTGRES_MAX_IDLE_CONNS must be between zero and POSTGRES_MAX_OPEN_CONNS")
	}
	lifetime, err := time.ParseDuration(EnvOrDefault("POSTGRES_CONN_MAX_LIFETIME", "30m"))
	if err != nil || lifetime <= 0 {
		return fmt.Errorf("POSTGRES_CONN_MAX_LIFETIME must be a positive duration")
	}
	db.SetMaxOpenConns(open)
	db.SetMaxIdleConns(idle)
	// Reuse connections across short bursts without holding peak capacity forever.
	db.SetConnMaxIdleTime(5 * time.Minute)
	db.SetConnMaxLifetime(lifetime)
	return nil
}
