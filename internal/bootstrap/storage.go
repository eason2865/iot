package bootstrap

import (
	"time"

	"iot/internal/pgstore"
	"iot/internal/runtimeconfig"
)

// OpenStore opens the business database with runtime credentials.
func OpenStore(ttl time.Duration) (*pgstore.PostgresStore, error) {
	dsn := runtimeconfig.EnvOrDefault("POSTGRES_DSN", "postgres://iot:iot123@localhost:5432/iot?sslmode=disable")
	return pgstore.OpenPostgresStore(dsn, ttl)
}
