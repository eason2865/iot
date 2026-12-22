package platform

import (
	"encoding/json"
	"testing"
	"time"

	"iot/internal/telemetry"
)

func TestMQTTBatchAtomicReceipts(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if _, err := s.CreateDeviceContext(ctx, Device{TenantID: "t", DeviceID: "e", ProductID: "energy-storage", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE devices SET product_id='energy-storage', model_version=1"); err != nil {
		t.Fatal(err)
	}
	sample := func(device, id string) telemetry.Record {
		return telemetry.Record{TenantID: "t", DeviceID: device, MsgID: id, Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":50}`)}
	}
	results := s.admitBatch(ctx, []telemetry.Record{sample("e", "a"), sample("d", "b")})
	for _, r := range results {
		if r.Outcome != telemetry.Stored || r.Record.ReceiptID == 0 || r.Record.Measurements["soc"] != 50 || r.Record.ReceivedAt != results[0].Record.ReceivedAt {
			t.Fatalf("batch result %+v", r)
		}
	}
	check := func(want int) {
		t.Helper()
		for _, query := range []string{"SELECT count(*) FROM telemetry_records", "SELECT count(*) FROM telemetry_receipts", "SELECT sum(samples) FROM telemetry_minutes", "SELECT count(*) FROM device_state WHERE connected", "SELECT count(*) FROM device_metric_latest WHERE value=50"} {
			var n int
			if err := s.db.QueryRow(query).Scan(&n); err != nil || n != want {
				t.Fatalf("%s got %d, err=%v", query, n, err)
			}
		}
	}
	check(2)
	results = s.admitBatch(ctx, []telemetry.Record{sample("e", "a"), sample("d", "c")})
	check(2)
	for i, want := range []telemetry.Outcome{telemetry.Duplicate, telemetry.Stored} {
		if results[i].Outcome != 0 || results[i].Record.ReceivedAt.IsZero() {
			t.Fatal(results)
		}
		if r := s.AdmitTelemetryContext(ctx, results[i].Record); r.Outcome != want {
			t.Fatal(r)
		}
	}
}

func TestMQTTBatchHonorsRulesAndRevocation(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if _, err := s.CreateDeviceContext(ctx, Device{TenantID: "t", DeviceID: "e", ProductID: "energy-storage", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE devices SET product_id='energy-storage',model_version=1;
 INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
 VALUES('t','energy-storage',1,'soc',40,'above',1)`); err != nil {
		t.Fatal(err)
	}
	rec := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "r", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":50}`)}
	other := rec
	other.DeviceID = "e"
	results := s.admitBatch(ctx, []telemetry.Record{rec, other})
	for _, r := range results {
		if r.Outcome != 0 || r.Record.ReceivedAt.IsZero() {
			t.Fatal(r)
		}
		if stored := s.AdmitTelemetryContext(ctx, r.Record); stored.Outcome != telemetry.Stored {
			t.Fatal(stored)
		}
	}
	var n int
	if err := s.db.QueryRow("SELECT count(*) FROM fleet_alarm_state").Scan(&n); err != nil || n != 2 {
		t.Fatalf("alarm state count %d err=%v", n, err)
	}
	if _, err := s.db.Exec("UPDATE devices SET secret_hash='' WHERE device_id='e'"); err != nil {
		t.Fatal(err)
	}
	results = s.admitBatch(ctx, []telemetry.Record{rec, other})
	if results[1].Outcome != telemetry.Denied {
		t.Fatal(results)
	}
}
