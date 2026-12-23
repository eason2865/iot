package platform

import (
	"context"

	"iot/internal/energy"
	energypg "iot/internal/energy/postgres"
)

func (s *PostgresStore) EnergySites(ctx context.Context, tenant, afterSite, afterProduct string) ([]energy.Site, error) {
	return energypg.ListSites(ctx, s.db, tenant, afterSite, afterProduct)
}
