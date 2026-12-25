package pgstore

import (
	"context"

	"iot/internal/readmodel"
	telemetrypg "iot/internal/telemetry/postgres"
)

func (s *PostgresStore) ListTelemetryArchives(ctx context.Context, tenant, after string) ([]readmodel.ArchiveEntry, error) {
	return telemetrypg.ListArchives(ctx, s.db, tenant, after)
}
