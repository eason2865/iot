package platform

import (
	"context"

	"iot/internal/energy"
)

func (s *PostgresStore) EnergySites(ctx context.Context, tenant, afterSite, afterProduct string) ([]energy.Site, error) {
	return energy.ListSites(ctx, s.db, tenant, afterSite, afterProduct)
}
