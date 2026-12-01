package platform

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The final claim is visible to other workers before the HTTP response arrives.
func TestFleetWebhookOrdersRecoveryDuringLastAttempt(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	_, err := s.db.ExecContext(ctx, `WITH rule AS (
		INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
		VALUES ('t','p',1,'offline',0,'above',1) RETURNING id
	), alarm AS (
		INSERT INTO fleet_alarms(tenant_id,device_id,rule_id,opened_at,recovered_at)
		SELECT 't','d',id,now(),now() FROM rule RETURNING id
	)
	INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body,attempts)
	SELECT 't',id,event,'{}',attempts FROM alarm CROSS JOIN
		(VALUES ('opened',7),('recovered',0)) AS pending(event,attempts) ORDER BY attempts DESC`)
	if err != nil {
		t.Fatal(err)
	}

	// Keep the first request in flight while another worker tries the same queue.
	entered := make(chan struct{})
	release := make(chan struct{})
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") == "" {
			t.Error("missing event ID")
		}
		var message struct{ Event string }
		if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
			t.Error(err)
			return
		}
		if message.Event == "opened" {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	}))
	defer sink.Close()
	hook, err := NewFleetWebhook("t", sink.URL, "example-32-byte-signing-key-for-test")
	if err != nil {
		t.Fatal(err)
	}
	hook.client.Transport = sink.Client().Transport
	done := make(chan error, 1)
	go func() {
		_, err := s.deliverFleetWebhook(ctx, hook)
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("last attempt never reached receiver: %v", err)
	}
	claimed, err := s.deliverFleetWebhook(ctx, hook)
	close(release)
	if firstErr := <-done; firstErr != nil {
		t.Fatal(firstErr)
	}
	if claimed || err != nil {
		t.Fatalf("recovery overtook open event: claimed=%v err=%v", claimed, err)
	}
	s.deliverFleetWebhookBatch(ctx, hook)
	var sent int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM fleet_webhook_outbox WHERE sent_at IS NOT NULL").Scan(&sent); err != nil || sent != 2 {
		t.Fatalf("sent=%d err=%v", sent, err)
	}
}
