package platform

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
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

func TestFailedWebhookRedelivery(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	var id int64
	err := s.db.QueryRowContext(ctx, `WITH rule AS (
		INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
		VALUES ('t','p',1,'offline',0,'above',1) RETURNING id
	), alarm AS (
		INSERT INTO fleet_alarms(tenant_id,device_id,rule_id,opened_at)
		SELECT 't','d',id,now() FROM rule RETURNING id
	) INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body,created_at,attempts)
	SELECT 't',id,'opened','{"value":3}',now()-interval '9 days',0 FROM alarm RETURNING id`).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}

	// An unscoped or differently scoped cleaner must preserve a registered destination.
	if err := s.RegisterFleetWebhook(ctx, &FleetWebhook{tenant: "t"}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterFleetWebhook(ctx, &FleetWebhook{tenant: "other"}); err != nil {
		t.Fatal(err)
	}
	var untouched int64
	if err := s.db.QueryRowContext(ctx, `INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body,created_at)
		SELECT tenant_id,alarm_id,'recovered','{}',created_at FROM fleet_webhook_outbox WHERE id=$1 RETURNING id`, id).Scan(&untouched); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupFleetWebhook(ctx, []string{"other"}); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupFleetWebhook(ctx, nil); err != nil {
		t.Fatal(err)
	}
	var retained int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM fleet_webhook_outbox WHERE tenant_id='t'").Scan(&retained); err != nil || retained != 2 {
		t.Fatal("active tenant backlog", retained, err)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE fleet_webhook_outbox SET attempts=7 WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, "DELETE FROM fleet_webhook_destinations WHERE tenant_id='t'"); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupFleetWebhook(ctx, []string{"other"}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT id FROM fleet_webhook_outbox WHERE id=$1", untouched).Scan(&untouched); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupFleetWebhook(ctx, []string{"t"}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT id FROM fleet_webhook_outbox WHERE id=$1", untouched).Scan(&untouched); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("expired unconfigured event", err)
	}

	type request struct{ key, signature, body string }
	var requests []request
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		requests = append(requests, request{r.Header.Get("Idempotency-Key"), r.Header.Get("X-IoT-Signature"), string(body)})
		if len(requests) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer sink.Close()
	hook, err := NewFleetWebhook("t", sink.URL, "example-32-byte-signing-key-for-test")
	if err != nil {
		t.Fatal(err)
	}
	hook.client.Transport = sink.Client().Transport
	if claimed, err := s.deliverFleetWebhook(ctx, hook); !claimed || err == nil {
		t.Fatal("expected last attempt to fail", err)
	}
	mustList := func(tenant string, before int64, expected int) {
		t.Helper()
		items, err := s.FailedWebhookDeliveries(ctx, tenant, before)
		if err != nil || len(items) != expected || (expected == 1 && items[0].ID != id) {
			t.Fatalf("list %q: %+v %v", tenant, items, err)
		}
	}
	mustList("t", 0, 0)
	if err = s.RetryWebhookDelivery(ctx, "t", id); !errors.Is(err, ErrConfigConflict) {
		t.Fatal("final lease", err)
	}
	if _, err = s.db.ExecContext(ctx, "UPDATE fleet_webhook_outbox SET available_at=now() WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	if err = s.cleanupFleetWebhook(ctx, nil); err != nil {
		t.Fatal(err)
	}
	mustList("t", 0, 1)
	mustList("t", id, 0)
	mustList("other", 0, 0)
	if err = s.RetryWebhookDelivery(ctx, "other", id); !errors.Is(err, ErrConfigConflict) {
		t.Fatal("foreign tenant", err)
	}

	results := make(chan error, 2)
	for range 2 {
		go func() { results <- s.RetryWebhookDelivery(ctx, "t", id) }()
	}
	var accepted, conflicts int
	for range 2 {
		err := <-results
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrConfigConflict):
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if accepted != 1 || conflicts != 1 {
		t.Fatalf("accepted=%d conflicts=%d", accepted, conflicts)
	}
	if err = s.cleanupFleetWebhook(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if claimed, err := s.deliverFleetWebhook(ctx, hook); !claimed || err != nil {
		t.Fatal("redelivery", err)
	}
	if len(requests) != 2 || requests[0] != requests[1] || requests[0].key != strconv.FormatInt(id, 10) {
		t.Fatalf("requests: %+v", requests)
	}
	mustList("t", 0, 0)
	if err = s.cleanupFleetWebhook(ctx, nil); err != nil {
		t.Fatal(err)
	}
	var sent bool
	if err = s.db.QueryRowContext(ctx, "SELECT sent_at IS NOT NULL FROM fleet_webhook_outbox WHERE id=$1", id).Scan(&sent); err != nil || !sent {
		t.Fatal("delivery receipt", err)
	}
	if _, err = s.db.ExecContext(ctx, "UPDATE fleet_webhook_outbox SET sent_at=now()-interval '8 days' WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	if err = s.cleanupFleetWebhook(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRowContext(ctx, "SELECT true FROM fleet_webhook_outbox WHERE id=$1", id).Scan(&sent); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("expired receipt", err)
	}
}
