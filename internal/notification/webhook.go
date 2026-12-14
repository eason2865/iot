package notification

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

type Webhook struct {
	tenant string
	url    string
	key    []byte
	client *http.Client
}

func NewWebhook(tenant, destination, secret string, transport http.RoundTripper) (*Webhook, error) {
	if tenant == "" && destination == "" && secret == "" {
		return nil, nil
	}
	u, err := url.Parse(destination)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		!contracts.IsValidTenantID(tenant) || len(secret) < 32 {
		return nil, errors.New("invalid FLEET_WEBHOOK_TENANT, FLEET_WEBHOOK_URL or FLEET_WEBHOOK_SECRET")
	}
	return &Webhook{tenant: tenant, url: u.String(), key: []byte(secret), client: &http.Client{
		Transport: transport, Timeout: 4 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

const WebhookConcurrency = 4

func (hook *Webhook) Run(ctx context.Context, db *sql.DB) {
	// Four independent senders claim one event at a time. The outbox query
	// serializes open and recovery for a single alarm across all replicas.
	var senders sync.WaitGroup
	for range WebhookConcurrency {
		senders.Go(func() {
			for ctx.Err() == nil {
				delay := 5 * time.Second
				if hook.DeliverBatch(ctx, db) {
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

func (hook *Webhook) DeliverBatch(ctx context.Context, db *sql.DB) bool {
	for range 32 {
		if ctx.Err() != nil {
			return false
		}
		op, cancel := context.WithTimeout(ctx, 10*time.Second)
		claimed, err := hook.Deliver(op, db)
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

func (hook *Webhook) Deliver(ctx context.Context, db *sql.DB) (bool, error) {
	var id int64
	var event string
	var payload json.RawMessage
	// A final attempt still owns its event while the HTTP request is in flight.
	// Its short lease lets another replica release the following event after a crash.
	err := db.QueryRowContext(ctx, `UPDATE fleet_webhook_outbox o SET attempts=o.attempts+1,
		available_at=now()+CASE WHEN o.attempts+1=`+attemptLimitSQL+` THEN interval '30 seconds'
			ELSE make_interval(secs=>30*(1<<o.attempts)) END
		WHERE id=(SELECT id FROM fleet_webhook_outbox WHERE tenant_id=$1 AND sent_at IS NULL AND attempts<`+attemptLimitSQL+` AND available_at<=now()
			AND NOT EXISTS (SELECT 1 FROM fleet_webhook_outbox prior WHERE prior.alarm_id=fleet_webhook_outbox.alarm_id
				AND prior.id<fleet_webhook_outbox.id AND prior.sent_at IS NULL AND (prior.attempts<`+attemptLimitSQL+` OR prior.available_at>now()))
			ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id,event,body`, hook.tenant).Scan(&id, &event, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	req, err := hook.signedRequest(ctx, id, event, payload)
	if err != nil {
		return true, err
	}
	res, err := hook.client.Do(req)
	if err != nil {
		return true, fmt.Errorf("webhook request failed for event %d", id)
	}
	res.Body.Close()
	if res.StatusCode/100 != 2 {
		return true, fmt.Errorf("webhook event %d returned HTTP %d", id, res.StatusCode)
	}
	_, err = db.ExecContext(ctx, `UPDATE fleet_webhook_outbox SET sent_at=now() WHERE id=$1`, id)
	return true, err
}

func (hook *Webhook) Tenant() string { return hook.tenant }

func (hook *Webhook) signedRequest(ctx context.Context, id int64, event string, payload json.RawMessage) (*http.Request, error) {
	body, err := json.Marshal(struct {
		ID    int64           `json:"id"`
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}{id, event, payload})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.url, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid fleet webhook request")
	}
	mac := hmac.New(sha256.New, hook.key)
	mac.Write(body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", strconv.FormatInt(id, 10))
	req.Header.Set("X-IoT-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	return req, nil
}
