package platform

import (
	"context"
	"log"
	"time"

	"iot/internal/notification"
)

// Remember configured destinations across replicas and restarts; no credentials are stored.
func (s *PostgresStore) RegisterFleetWebhook(ctx context.Context, tenant string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO fleet_webhook_destinations(tenant_id) VALUES($1) ON CONFLICT DO NOTHING`, tenant)
	return err
}

func (s *PostgresStore) RunFleetMaintenance(ctx context.Context, tenants []string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var cycle int
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cycle++
			op, cancel := context.WithTimeout(ctx, 10*time.Second)
			if err := s.EvaluateFleetOffline(op, tenants); err != nil && ctx.Err() == nil {
				log.Printf("fleet offline evaluation failed: %v", err)
			}
			if cycle%12 == 0 {
				if err := s.cleanupFleetWebhook(op, tenants); err != nil && ctx.Err() == nil {
					log.Printf("fleet webhook cleanup failed: %v", err)
				}
			}
			cancel()
		}
	}
}

func (s *PostgresStore) RunFleetWebhook(ctx context.Context, hook *notification.Webhook) {
	hook.Run(ctx, s.db)
}

func (s *PostgresStore) cleanupFleetWebhook(ctx context.Context, tenants []string) error {
	// No destination is configured for most tenants. Expire their untouched events,
	// but preserve any failed delivery or manual retry until acknowledged.
	_, err := s.db.ExecContext(ctx, `DELETE FROM fleet_webhook_outbox WHERE id IN (
		SELECT id FROM fleet_webhook_outbox
		WHERE (coalesce(cardinality($1::text[]),0)=0 OR tenant_id=ANY($1)) AND (
		  sent_at < now()-interval '7 days' OR (
		    attempts=0 AND requeued_at IS NULL AND sent_at IS NULL AND created_at < now()-interval '7 days'
		    AND NOT EXISTS(SELECT 1 FROM fleet_webhook_destinations d WHERE d.tenant_id=fleet_webhook_outbox.tenant_id)))
		ORDER BY id LIMIT 1000 FOR UPDATE SKIP LOCKED)`, tenants)
	return err
}

type FailedWebhookDelivery struct {
	ID, AlarmID int64
	Event       string
	CreatedAt   time.Time
}

func (s *PostgresStore) FailedWebhookDeliveries(ctx context.Context, tenant string, before int64) ([]FailedWebhookDelivery, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,alarm_id,event,created_at FROM fleet_webhook_outbox
		WHERE tenant_id=$1 AND ($2::bigint=0 OR id<$2) AND attempts=8 AND sent_at IS NULL AND available_at<=now()
		ORDER BY id DESC LIMIT 51`, tenant, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []FailedWebhookDelivery
	for rows.Next() {
		var d FailedWebhookDelivery
		if err := rows.Scan(&d.ID, &d.AlarmID, &d.Event, &d.CreatedAt); err != nil {
			return nil, err
		}
		items = append(items, d)
	}
	return items, rows.Err()
}

func (s *PostgresStore) RetryWebhookDelivery(ctx context.Context, tenant string, id int64) error {
	result, err := s.db.ExecContext(ctx, `UPDATE fleet_webhook_outbox SET attempts=0,available_at=now(),requeued_at=now()
		WHERE tenant_id=$1 AND id=$2 AND attempts=8 AND sent_at IS NULL AND available_at<=now()`, tenant, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return ErrConfigConflict
	}
	return err
}
