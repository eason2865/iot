package platform

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"iot/internal/contracts"
)

type FleetWebhook struct {
	tenant string
	url    string
	key    []byte
	client *http.Client
}

func NewFleetWebhook(tenant, destination, secret string) (*FleetWebhook, error) {
	if tenant == "" && destination == "" && secret == "" {
		return nil, nil
	}
	u, err := url.Parse(destination)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		!contracts.IsValidTenantID(tenant) || len(secret) < 32 {
		return nil, errors.New("invalid FLEET_WEBHOOK_TENANT, FLEET_WEBHOOK_URL or FLEET_WEBHOOK_SECRET")
	}
	return &FleetWebhook{tenant: tenant, url: u.String(), key: []byte(secret), client: &http.Client{
		Timeout: 4 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Remember configured destinations across replicas and restarts; no credentials are stored.
func (s *PostgresStore) RegisterFleetWebhook(ctx context.Context, hook *FleetWebhook) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO fleet_webhook_destinations(tenant_id) VALUES($1) ON CONFLICT DO NOTHING`, hook.tenant)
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

const webhookConcurrency = 4

func (s *PostgresStore) RunFleetWebhook(ctx context.Context, hook *FleetWebhook) {
	// Four independent senders claim one event at a time. The outbox query
	// serializes open and recovery for a single alarm across all replicas.
	var senders sync.WaitGroup
	for range webhookConcurrency {
		senders.Go(func() {
			for ctx.Err() == nil {
				delay := 5 * time.Second
				if s.deliverFleetWebhookBatch(ctx, hook) {
					delay = 100 * time.Millisecond
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		})
	}
	senders.Wait()
}

func (s *PostgresStore) deliverFleetWebhookBatch(ctx context.Context, hook *FleetWebhook) bool {
	for range 32 {
		if ctx.Err() != nil {
			return false
		}
		op, cancel := context.WithTimeout(ctx, 10*time.Second)
		claimed, err := s.deliverFleetWebhook(op, hook)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("fleet webhook delivery pending: %v", err)
		}
		if !claimed {
			return false
		}
	}
	return true
}

func (s *PostgresStore) deliverFleetWebhook(ctx context.Context, hook *FleetWebhook) (bool, error) {
	var id int64
	var event string
	var payload json.RawMessage
	// A final attempt still owns its event while the HTTP request is in flight.
	// Its short lease lets another replica release the following event after a crash.
	err := s.db.QueryRowContext(ctx, `UPDATE fleet_webhook_outbox o SET attempts=o.attempts+1,
		available_at=now()+CASE WHEN o.attempts=7 THEN interval '30 seconds'
			ELSE make_interval(secs=>30*(1<<o.attempts)) END
		WHERE id=(SELECT id FROM fleet_webhook_outbox WHERE tenant_id=$1 AND sent_at IS NULL AND attempts<8 AND available_at<=now()
			AND NOT EXISTS (SELECT 1 FROM fleet_webhook_outbox prior WHERE prior.alarm_id=fleet_webhook_outbox.alarm_id
				AND prior.id<fleet_webhook_outbox.id AND prior.sent_at IS NULL AND (prior.attempts<8 OR prior.available_at>now()))
			ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id,event,body`, hook.tenant).Scan(&id, &event, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	body, err := json.Marshal(struct {
		ID    int64           `json:"id"`
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}{id, event, payload})
	if err != nil {
		return true, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.url, bytes.NewReader(body))
	if err != nil {
		return true, errors.New("invalid fleet webhook request")
	}
	mac := hmac.New(sha256.New, hook.key)
	mac.Write(body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", strconv.FormatInt(id, 10))
	req.Header.Set("X-IoT-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	res, err := hook.client.Do(req)
	if err != nil {
		return true, fmt.Errorf("webhook request failed for event %d", id)
	}
	res.Body.Close()
	if res.StatusCode/100 != 2 {
		return true, fmt.Errorf("webhook event %d returned HTTP %d", id, res.StatusCode)
	}
	_, err = s.db.ExecContext(ctx, `UPDATE fleet_webhook_outbox SET sent_at=now() WHERE id=$1`, id)
	return true, err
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
