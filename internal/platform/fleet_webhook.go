package platform

import (
	"context"
	"database/sql"
	"log"
	"sync"
	"time"

	"iot/internal/notification"
)

// Remember configured destinations across replicas and restarts; no credentials are stored.
func (s *PostgresStore) RegisterFleetWebhook(ctx context.Context, tenant string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO fleet_webhook_destinations(tenant_id) VALUES($1) ON CONFLICT DO NOTHING`, tenant)
	return err
}

func (s *PostgresStore) RunFleetMaintenance(ctx context.Context, tenants []string) {
	var tasks sync.WaitGroup
	schedule := func(interval time.Duration, name string, run func(context.Context, []string) error) {
		tasks.Go(func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					op, cancel := context.WithTimeout(ctx, 10*time.Second)
					err := run(op, tenants)
					cancel()
					if err != nil && ctx.Err() == nil {
						log.Printf("%s failed: %v", name, err)
					}
				}
			}
		})
	}
	schedule(5*time.Second, "fleet offline evaluation", s.EvaluateFleetOffline)
	schedule(time.Minute, "fleet webhook cleanup", s.cleanupFleetWebhook)
	tasks.Wait()
}

func (s *PostgresStore) RunFleetWebhook(ctx context.Context, hook *notification.Webhook) {
	hook.Run(ctx, s.db)
}

func (s *PostgresStore) cleanupFleetWebhook(ctx context.Context, tenants []string) error {
	return notification.Cleanup(ctx, s.db, tenants)
}

type FailedWebhookDelivery = notification.FailedWebhookDelivery

func (s *PostgresStore) FailedWebhookDeliveries(ctx context.Context, tenant string, before int64) ([]FailedWebhookDelivery, error) {
	return notification.FailedDeliveries(ctx, s.db, tenant, before)
}

func (s *PostgresStore) RetryWebhookDelivery(ctx context.Context, tenant string, id int64) error {
	err := notification.RetryDelivery(ctx, s.db, tenant, id)
	if err == sql.ErrNoRows {
		return ErrConfigConflict
	}
	return err
}
