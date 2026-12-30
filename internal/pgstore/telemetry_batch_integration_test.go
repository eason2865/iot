package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"iot/internal/device"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
	telemetrypg "iot/internal/telemetry/postgres"
)

type modelQueryCounter struct {
	*sql.Tx
	count int
}

func (q *modelQueryCounter) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	q.count++
	return q.Tx.QueryRowContext(ctx, query, args...)
}

func TestTelemetryBatchLoadsEachBindingOnce(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateTenantContext(ctx, device.Tenant{ID: "other", Name: "Other"}); err != nil {
		t.Fatal(err)
	}
	bindings := []struct {
		tenant, product, metric string
		version                 int
	}{
		{"t", "meter", "x", 1}, {"t", "meter", "y", 2},
		{"t", "pump", "z", 1}, {"other", "meter", "w", 1},
	}
	for _, b := range bindings {
		m := productmodel.Model{ID: b.product, Label: "Batch", Version: b.version,
			Metrics: []productmodel.Metric{{Key: b.metric, Label: "Value", Max: 100}}}
		if err := s.PublishProductModel(ctx, b.tenant, m); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	counter := &modelQueryCounter{Tx: tx}
	rows := make([]telemetry.Record, 16)
	products := make([]string, len(rows))
	for i := range rows {
		b := bindings[i%len(bindings)]
		products[i] = b.product
		rows[i] = telemetry.Record{TenantID: b.tenant, ModelVersion: b.version,
			Payload: []byte(fmt.Sprintf(`{"%s":%d}`, b.metric, i+1))}
	}
	if err := measureBatch(ctx, counter, rows, products); err != nil {
		t.Fatal(err)
	}
	if counter.count != len(bindings) {
		t.Fatalf("read %d models for %d bindings", counter.count, len(bindings))
	}
	for i, r := range rows {
		if r.Measurements[bindings[i%len(bindings)].metric] != float64(i+1) {
			t.Fatalf("row %d has wrong measurements %v", i, r.Measurements)
		}
	}
}

func TestMQTTBatchAtomicReceipts(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "e", ProductID: "energy-storage", Secret: "example-device-secret"}); err != nil {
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

func mqttBatchStoreWithRule(t *testing.T) *PostgresStore {
	t.Helper()
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "e", ProductID: "energy-storage", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE devices SET product_id='energy-storage',model_version=1;
 INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
 VALUES('t','energy-storage',1,'soc',40,'above',1)`); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMQTTBatchSnapshotTimeoutStaysHistorical(t *testing.T) {
	s, ctx := mqttBatchStoreWithRule(t), t.Context()

	// Reserve one connection for the table lock and set lock_timeout on the
	// only other connection. The caller's deadline must not cause the failure.
	s.db.SetMaxOpenConns(2)
	lock, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.ExecContext(ctx, "LOCK TABLE devices IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.ExecContext(ctx, "SET lock_timeout='100ms'"); err != nil {
		t.Fatal(err)
	}
	a := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "before", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":50}`)}
	b := a
	b.DeviceID = "e"
	bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	results := s.admitBatch(bounded, []telemetry.Record{a, b})
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	for _, r := range results {
		var dbErr *pgconn.PgError
		if r.Outcome != telemetry.Retry || !errors.As(r.Err, &dbErr) || dbErr.Code != "55P03" ||
			r.Record.ReceivedAt.IsZero() || !r.Record.Backfill || r.Record.ActivationVersion != 0 {
			t.Fatalf("expected historical retry after lock timeout: %+v", r)
		}
		for _, state := range []string{"disabled", "active"} {
			if err := updateCurrentDevice(ctx, s, "t", r.Record.DeviceID, device.Update{Lifecycle: state}); err != nil {
				t.Fatal(err)
			}
		}
		if stored := s.AdmitTelemetryContext(ctx, r.Record); stored.Outcome != telemetry.Stored || !stored.Record.Backfill {
			t.Fatalf("retry after reactivation: %+v", stored)
		}
	}
	for query, want := range map[string]int{
		"SELECT count(*) FROM telemetry_records WHERE backfill": 2,
		"SELECT count(*) FROM device_state WHERE connected":     0,
		"SELECT count(*) FROM device_metric_latest":             0,
		"SELECT count(*) FROM fleet_alarm_state":                0,
	} {
		var n int
		if err := s.db.QueryRow(query).Scan(&n); err != nil || n != want {
			t.Fatalf("%s got %d want %d, err=%v", query, n, want, err)
		}
	}
}

func TestPendingBatchRequiresMatchingLiveReceipts(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if _, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at)
 VALUES ('t','d','a',1,'telemetry','v1',now()), ('t','d','b',2,'telemetry','v1',now())`); err != nil {
		t.Fatal(err)
	}
	var batch []telemetry.Record
	for _, id := range []string{"b", "a"} {
		r, err := telemetrypg.ReadReceipt(ctx, s.db, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: id})
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, r)
	}
	got, err := s.ReadPendingTelemetry(ctx, batch)
	if err != nil || len(got) != 2 || got[0].MsgID != "b" || got[1].MsgID != "a" {
		t.Fatalf("pending batch %+v, err=%v", got, err)
	}
	for _, change := range []string{
		"UPDATE telemetry_receipts SET received_at=received_at+interval '1 second' WHERE msg_id='a'",
		"UPDATE telemetry_receipts SET received_at=received_at-interval '1 second', archived_at=now() WHERE msg_id='a'",
		"DELETE FROM telemetry_receipts WHERE msg_id='a'",
	} {
		if _, err := s.db.Exec(change); err != nil {
			t.Fatal(err)
		}
		if got, err := s.ReadPendingTelemetry(ctx, batch); err != nil || got != nil {
			t.Fatalf("expected fallback after %s, got %+v, err=%v", change, got, err)
		}
	}
}

func TestMQTTBatchHonorsRulesAndRevocation(t *testing.T) {
	s, ctx := mqttBatchStoreWithRule(t), t.Context()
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

func TestMQTTBatchAppliesOnlyBoundMeasurements(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "e", ProductID: "energy-storage", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	for i, payload := range []string{`{"soc":45}`, `{"soc":53}`, `{"extra":8}`} {
		r := telemetry.Record{TenantID: "t", DeviceID: "e", MsgID: fmt.Sprint(i), Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(payload)}
		unbound := r
		unbound.DeviceID = "d"
		for _, a := range s.admitBatch(ctx, []telemetry.Record{r, unbound}) {
			if a.Outcome != telemetry.Stored {
				t.Fatalf("sample %d: %+v", i, a)
			}
		}
	}
	var seen, latest, correct int
	err := s.db.QueryRow(`SELECT (SELECT count(*) FROM device_state WHERE connected AND last_msg_id='2'), count(*),
 count(*) FILTER(WHERE device_id='e' AND metric='soc' AND value=53 AND msg_id='1') FROM device_metric_latest`).Scan(&seen, &latest, &correct)
	if err != nil || seen != 2 || latest != 1 || correct != 1 {
		t.Fatalf("seen=%d latest=%d correct=%d err=%v", seen, latest, correct, err)
	}
}
