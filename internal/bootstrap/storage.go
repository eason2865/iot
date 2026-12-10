package bootstrap

import (
	"fmt"
	"strconv"
	"time"

	"iot/internal/platform"
	"iot/internal/runtimeconfig"
)

// OpenStore opens the business database using the configured migration policy.
func OpenStore(ttl time.Duration) (*platform.PostgresStore, error) {
	dsn := runtimeconfig.EnvOrDefault("POSTGRES_DSN", "postgres://iot:iot123@localhost:5432/iot?sslmode=disable")
	autoMigrate, err := strconv.ParseBool(runtimeconfig.EnvOrDefault("POSTGRES_AUTO_MIGRATE", "true"))
	if err != nil {
		return nil, fmt.Errorf("POSTGRES_AUTO_MIGRATE must be true or false")
	}
	return platform.OpenPostgresStore(dsn, ttl, autoMigrate)
}
