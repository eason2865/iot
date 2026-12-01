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
	"time"

	"iot/internal/contracts"
)

type EnergyWebhook struct {
	tenant string
	url    string
	key    []byte
	client *http.Client
}

func NewEnergyWebhook(tenant, destination, secret string) (*EnergyWebhook, error) {
	if tenant == "" && destination == "" && secret == "" {
		return nil, nil
	}
	u, err := url.Parse(destination)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		!contracts.IsValidTenantID(tenant) || len(secret) < 32 {
		return nil, errors.New("invalid ENERGY_WEBHOOK_TENANT, ENERGY_WEBHOOK_URL or ENERGY_WEBHOOK_SECRET")
	}
	return &EnergyWebhook{tenant: tenant, url: u.String(), key: []byte(secret), client: &http.Client{
		Timeout: 4 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (s *PostgresStore) RunEnergyMaintenance(ctx context.Context, hook *EnergyWebhook) {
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
			if err := s.EvaluateEnergyOffline(op); err != nil && ctx.Err() == nil {
				log.Printf("energy offline evaluation failed: %v", err)
			}
			if hook != nil {
				if err := s.deliverEnergyWebhook(op, hook); err != nil && ctx.Err() == nil {
					log.Printf("energy webhook delivery pending: %v", err)
				}
			}
			if cycle%12 == 0 {
				if _, err := s.db.ExecContext(op, `DELETE FROM energy_webhook_outbox WHERE id IN (
				    SELECT id FROM energy_webhook_outbox WHERE created_at<now()-interval '7 days' ORDER BY id LIMIT 1000)`); err != nil && ctx.Err() == nil {
					log.Printf("energy webhook cleanup failed: %v", err)
				}
			}
			cancel()
		}
	}
}

func (s *PostgresStore) deliverEnergyWebhook(ctx context.Context, hook *EnergyWebhook) error {
	var id int64
	var event string
	var payload json.RawMessage
	err := s.db.QueryRowContext(ctx, `UPDATE energy_webhook_outbox o SET attempts=o.attempts+1,
		available_at=now()+make_interval(secs=>30*(1<<LEAST(o.attempts,7)))
		WHERE id=(SELECT id FROM energy_webhook_outbox WHERE tenant_id=$1 AND sent_at IS NULL AND attempts<8 AND available_at<=now()
			AND NOT EXISTS (SELECT 1 FROM energy_webhook_outbox prior WHERE prior.alarm_id=energy_webhook_outbox.alarm_id
				AND prior.id<energy_webhook_outbox.id AND prior.sent_at IS NULL AND prior.attempts<8)
			ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id,event,body`, hook.tenant).Scan(&id, &event, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	body, err := json.Marshal(struct {
		ID    int64           `json:"id"`
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}{id, event, payload})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.url, bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid energy webhook request")
	}
	mac := hmac.New(sha256.New, hook.key)
	mac.Write(body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", strconv.FormatInt(id, 10))
	req.Header.Set("X-IoT-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	res, err := hook.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook request failed for event %d", id)
	}
	res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("webhook event %d returned HTTP %d", id, res.StatusCode)
	}
	_, err = s.db.ExecContext(ctx, `UPDATE energy_webhook_outbox SET sent_at=now() WHERE id=$1`, id)
	return err
}
