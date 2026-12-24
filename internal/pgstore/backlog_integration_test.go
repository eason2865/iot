package pgstore

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/instrument"
	"iot/internal/notification"
)

func TestOfflineBatchesReconnectAndBacklog(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: "energy-storage", Metric: "offline", DurationSec: 60}))
	_, err := s.db.Exec(`UPDATE fleet_rules SET created_at=now()-interval '1 hour';
 INSERT INTO devices(tenant_id,device_id,product_id,model_version,secret_hash,created_at)
 SELECT 't','probe-'||n,'energy-storage',1,'test',now()-interval '1 hour' FROM generate_series(1,1001) n`)
	check(err)
	s.AttachMetrics(instrument.NewMetrics())
	_, err = s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "probe-999", MsgID: "returned", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{"soc":50}`)})
	check(err)
	metrics := NewBacklogMetrics(s.metrics)
	check(metrics.sampleStorage(ctx, s.db))
	check(metrics.Sample(ctx, s))
	before := httptest.NewRecorder()
	s.metrics.Handler().ServeHTTP(before, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(before.Body.String(), `iot_backlog_records{queue="offline"} 1000`) {
		t.Fatal("wrong outstanding offline count")
	}
	check(s.EvaluateFleetOffline(ctx, nil))
	var opened, recovered int
	check(s.db.QueryRow("SELECT count(*) FILTER(WHERE event='opened'),count(*) FILTER(WHERE event='recovered') FROM fleet_webhook_outbox").Scan(&opened, &recovered))
	if opened != 1001 || recovered != 1 {
		t.Fatalf("opened=%d recovered=%d", opened, recovered)
	}
	ctx, cancel := context.WithCancel(ctx)
	entered := make(chan struct{}, 10)
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
		}
		<-ctx.Done()
	}))
	defer sink.Close()
	defer cancel()
	hook, err := notification.NewWebhook("t", sink.URL, "example-32-byte-signing-key-for-test", sink.Client().Transport)
	check(err)
	check(s.RegisterFleetWebhook(ctx, hook.Tenant()))
	_, err = s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	check(err)
	check(metrics.Sample(ctx, s))
	w := httptest.NewRecorder()
	s.metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`iot_backlog_records{queue="offline"} 0`, `iot_backlog_records{queue="webhook"} 1002`, `iot_backlog_records{queue="tdengine"} 1`, `iot_backlog_records{queue="tdengine_leased"} 0`, `iot_backlog_records{queue="command"} 1`, "iot_devices_online 1\n", "iot_devices_active 1002", "go_sql_wait_count_total", "iot_backlog_sample_up 1"} {
		if !strings.Contains(w.Body.String(), want) {
			t.Error("missing metric", want)
		}
	}
	done := make(chan struct{})
	go func() { defer close(done); s.RunFleetWebhook(ctx, hook) }()
	for range notification.WebhookConcurrency {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("no concurrent delivery")
		}
	}
	select {
	case <-entered:
		t.Fatal("delivery concurrency exceeded")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	<-done
}
