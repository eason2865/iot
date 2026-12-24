package pgstore

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"iot/internal/alarm"
	"iot/internal/contracts"
	inventory "iot/internal/device"
	insight "iot/internal/insights/domain"
	"iot/internal/notification"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
)

func TestFleetWorkspaceLifecycle(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const secret = "example-local-device-secret"
	devices := []inventory.Registration{
		{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "station-1", Secret: secret},
		{DeviceID: "aggregator", ProductID: productmodel.VPPProduct, SiteID: "station-1", Secret: secret},
	}
	must(store.ImportFleetDevices(ctx, "t", devices))
	for _, device := range devices {
		status, err := store.GetDeviceStatusContext(ctx, "t", device.DeviceID)
		if err != nil || status.Online || !status.LastSeenAt.IsZero() {
			t.Fatalf("initial imported status: %+v %v", status, err)
		}
	}
	err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: "partial", ProductID: productmodel.StorageProduct, SiteID: "station-2", Secret: secret}, devices[0]})
	if !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected duplicate, got %v", err)
	}
	if _, err := store.GetDeviceContext(ctx, "t", "partial"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("failed batch left a device behind: %v", err)
	}
	if _, err := store.GetDeviceStatusContext(ctx, "t", "partial"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("rolled back registration left status: %v", err)
	}
	must(store.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "batteryTemperatureC", Threshold: 55, Direction: "above", DurationSec: 3}))
	must(store.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.VPPProduct, Metric: "offline", DurationSec: 1}))
	// Use controlled receive timestamps to exercise the timer without sleeping.
	now := time.Now().UTC()
	if _, err := store.db.ExecContext(ctx, `UPDATE fleet_rules SET created_at=now()-interval '30 seconds'`); err != nil {
		t.Fatal(err)
	}
	record := func(id, device, payload string, when time.Time) error {
		_, err := store.RestoreTelemetryContext(ctx, telemetry.Record{MsgID: id, TenantID: "t", DeviceID: device, Type: "telemetry", Version: "v1", Ts: when.UnixMilli(), ReceivedAt: when, Payload: json.RawMessage(payload)})
		return err
	}
	if err := record("invalid", "battery", `{"soc":120}`, now); !errors.Is(err, contracts.ErrInvalidEnvelope) {
		t.Fatalf("bad point accepted: %v", err)
	}
	must(record("hot-1", "battery", `{"batteryTemperatureC":59}`, now.Add(-7*time.Second)))
	must(record("hot-2", "battery", `{"batteryTemperatureC":60}`, now.Add(-4*time.Second)))
	must(record("hot-3", "battery", `{"batteryTemperatureC":61}`, now.Add(-3*time.Second)))
	must(record("normal", "battery", `{"batteryTemperatureC":42,"availableEnergyKwh":80,"activePowerKw":12}`, now.Add(-2*time.Second)))
	if _, err := store.db.ExecContext(ctx, `UPDATE devices SET created_at=now()-interval '30 seconds' WHERE device_id='aggregator'`); err != nil {
		t.Fatal(err)
	}
	newSite := "station-2"
	must(updateCurrentDevice(ctx, store, "t", "aggregator", inventory.Update{SiteID: &newSite, Lifecycle: "active"}))
	must(store.EvaluateFleetOffline(ctx, nil))
	must(record("online", "aggregator", `{"availableUpKw":18,"availableDownKw":9,"activePowerKw":30}`, time.Now().UTC()))
	alarms, err := store.FleetAlarms(ctx, "t", 0, 0)
	must(err)
	if len(alarms) != 2 || alarms[0].Rule.Metric != "offline" || alarms[0].Recovered == nil || alarms[1].Recovered == nil ||
		alarms[1].Value == nil || *alarms[1].Value != 60 {
		t.Fatalf("unexpected alarm transitions: %+v", alarms)
	}
	must(store.ConfirmFleetAlarm(ctx, "t", alarms[1].ID, "operator", "Checked the temperature trend"))
	if err := store.ConfirmFleetAlarm(ctx, "other", alarms[1].ID, "operator", ""); !errors.Is(err, contracts.ErrConfigConflict) {
		t.Fatalf("cross-tenant confirmation: %v", err)
	}
	history, _, err := store.FleetHistory(ctx, "t", "battery", "batteryTemperatureC", now.Add(-time.Minute), now, true)
	must(err)
	if len(history) != 1 || history[0].Count != 4 || history[0].Value != 55.5 {
		t.Fatalf("unexpected chart data: %+v", history)
	}
	sites, err := store.EnergySites(ctx, "t", "", "")
	must(err)
	if len(sites) != 2 || sites[0].Metrics["availableEnergyKwh"].Value == nil || *sites[0].Metrics["availableEnergyKwh"].Value != 80 ||
		sites[1].Metrics["availableUpKw"].Value == nil || *sites[1].Metrics["availableUpKw"].Value != 18 {
		t.Fatalf("unexpected separate storage / VPP totals: %+v", sites)
	}

	settings := contracts.ShadowSettings{ReportIntervalSeconds: new(int64(15))}
	must(store.SetDesiredShadow(ctx, "t", "battery", 0, settings))
	shadow, err := store.FleetShadow(ctx, "t", "battery")
	must(err)
	if shadow.Version != 1 || shadow.InSync {
		t.Fatalf("expected pending state: %+v", shadow)
	}
	must(store.ReportShadow(ctx, "t", "battery", shadow.Version, settings))
	must(store.ReportShadow(ctx, "t", "battery", shadow.Version, settings))
	shadow, err = store.FleetShadow(ctx, "t", "battery")
	must(err)
	if !shadow.InSync {
		t.Fatalf("reported revision did not sync: %+v", shadow)
	}
	if err := store.SetDesiredShadow(ctx, "t", "battery", 0, settings); !errors.Is(err, contracts.ErrConfigConflict) {
		t.Fatalf("stale write not rejected: %v", err)
	}

	const signingKey = "example-32-byte-signing-key-for-test"
	var requests atomic.Int32
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte(signingKey))
		mac.Write(body)
		if r.Header.Get("X-IoT-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) || r.Header.Get("Idempotency-Key") == "" {
			t.Error("invalid webhook headers")
		}
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer sink.Close()
	hook, err := notification.NewWebhook("t", sink.URL, signingKey, sink.Client().Transport)
	must(err)
	if claimed, err := hook.Deliver(ctx, store.db); !claimed || err == nil {
		t.Fatal("webhook error was not reported")
	}
	_, err = store.db.ExecContext(ctx, `UPDATE fleet_webhook_outbox SET available_at=now() WHERE attempts=1`)
	must(err)
	hook.DeliverBatch(ctx, store.db)
	if requests.Load() != 5 {
		t.Fatalf("expected four events and a retry, got %d requests", requests.Load())
	}

	cmd, err := store.CreateCommandWithKey(t.Context(), "t", "battery", "", nil)
	must(err)
	must(updateCurrentDevice(ctx, store, "t", "battery", inventory.Update{Revoke: true}))
	cmd, err = store.GetCommandContext(ctx, cmd.ID)
	must(err)
	if ok, err := store.AuthenticateDeviceContext(ctx, "t", "battery", secret); err != nil || cmd.Status != contracts.CommandStatusFailed || ok {
		t.Fatalf("credential revocation did not stop queued commands: %s", cmd.Status)
	}
}

func TestEnergySitesPartialMeasurementsAndFreshness(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	const secret = "example-local-device-secret"
	if err := s.ImportFleetDevices(ctx, "t", []inventory.Registration{
		{DeviceID: "a", ProductID: "energy-storage", SiteID: "site", Secret: secret}, {DeviceID: "b", ProductID: "energy-storage", SiteID: "site", Secret: secret}, {DeviceID: "c", ProductID: "energy-storage", SiteID: "site", Secret: secret},
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	put := func(device, id, body string, received time.Time) error {
		_, err := s.RestoreTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: device, MsgID: id, Type: "telemetry", Version: "v1", Ts: received.UnixMilli(), ReceivedAt: received, Payload: json.RawMessage(body)})
		return err
	}
	for _, sample := range []struct {
		device, id, body string
		at               time.Time
	}{
		{"a", "power", `{"activePowerKw":0}`, now.Add(-time.Minute)},
		{"a", "late", `{"activePowerKw":20}`, now.Add(-2 * time.Minute)},
		{"a", "soc", `{"soc":65}`, now},
		{"b", "stale", `{"activePowerKw":40,"availableEnergyKwh":10}`, now.Add(-16 * time.Minute)},
	} {
		if err := put(sample.device, sample.id, sample.body, sample.at); err != nil {
			t.Fatal(err)
		}
	}
	if err := put("b", "stale", `{"activePowerKw":999}`, now); !errors.Is(err, telemetry.ErrDuplicate) {
		t.Fatalf("expected duplicate: %v", err)
	}
	sites, err := s.EnergySites(ctx, "t", "", "")
	if err != nil || len(sites) != 1 {
		t.Fatalf("sites=%v err=%v", sites, err)
	}
	site := sites[0]
	power := site.Metrics["activePowerKw"]
	capacity := site.Metrics["availableEnergyKwh"]
	if site.Devices != 3 || power.Value == nil || *power.Value != 0 || power.FreshDevices != 1 || power.StaleDevices != 1 ||
		capacity.Value != nil || capacity.FreshDevices != 0 || capacity.StaleDevices != 1 || len(site.Metrics) != 2 {
		t.Fatalf("unexpected coverage: %+v", site)
	}
}

func TestEnergyPageSplitsSiteBetweenProducts(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	_, err := s.db.Exec(`INSERT INTO devices(tenant_id,device_id,product_id,site_id,secret_hash)
 SELECT 't',p||i,p,lpad(i::text,3,'0'),'fixture' FROM generate_series(1,51) i
 CROSS JOIN (VALUES ('energy-storage'),('virtual-power-plant')) AS products(p)
 WHERE i<>1 OR p='energy-storage'`)
	if err != nil {
		t.Fatal(err)
	}
	sites, err := s.EnergySites(ctx, "t", "", "")
	if err != nil || len(sites) != 101 || sites[99].SiteID != "051" || sites[99].ProductID != "energy-storage" {
		t.Fatalf("first site page boundary: %v %v", sites, err)
	}
	sites, err = s.EnergySites(ctx, "t", sites[99].SiteID, sites[99].ProductID)
	if err != nil || len(sites) != 1 || sites[0].SiteID != "051" || sites[0].ProductID != "virtual-power-plant" {
		t.Fatalf("second site page: %v %v", sites, err)
	}
}

func TestRetirementClosesOfflineAlarm(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	if err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: "car", ProductID: productmodel.VehicleProduct, SiteID: "depot", Secret: "example-local-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.VehicleProduct, Metric: "offline", DurationSec: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE devices SET created_at=now()-interval '1 minute'; UPDATE fleet_rules SET created_at=now()-interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	if err := store.EvaluateFleetOffline(ctx, []string{"other"}); err != nil {
		t.Fatal(err)
	}
	if alarms, err := store.FleetAlarms(ctx, "t", 0, 0); err != nil || len(alarms) != 0 {
		t.Fatalf("outside worker scope: %v %v", alarms, err)
	}
	if err := store.EvaluateFleetOffline(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := updateCurrentDevice(ctx, store, "t", "car", inventory.Update{Lifecycle: "retired"}); err != nil {
		t.Fatal(err)
	}
	if err := store.EvaluateFleetOffline(ctx, nil); err != nil {
		t.Fatal(err)
	}
	alarms, err := store.FleetAlarms(ctx, "t", 0, 0)
	if err != nil || len(alarms) != 1 || alarms[0].Retired == nil || alarms[0].Recovered != nil {
		t.Fatalf("after retirement: %+v, %v", alarms, err)
	}
	var count int
	if err := store.db.QueryRow(`SELECT count(*) FROM fleet_webhook_outbox WHERE alarm_id=$1 AND event='retired' AND body->>'reason'='device_retired'`, alarms[0].ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("retirement events %d: %v", count, err)
	}
	until := alarms[0].Retired.Add(time.Hour)
	during, _, err := store.VehicleAlarmWindow(ctx, "t", "car", alarms[0].Opened, until)
	if err != nil || len(during) != 1 || during[0].Closed == nil || during[0].Recovered != nil {
		t.Fatalf("retirement window: %v, %v", during, err)
	}
	after, _, err := store.VehicleAlarmWindow(ctx, "t", "car", *alarms[0].Retired, until)
	if err != nil || len(after) != 0 {
		t.Fatalf("post-retirement window: %v, %v", after, err)
	}
}

func TestFleetRuleReplacementPreservesAlarmHistory(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	rule := alarm.Rule{ProductID: productmodel.StorageProduct, ModelVersion: 1, Metric: "soc", Threshold: 60, Direction: "above", DurationSec: 1}
	if err := s.SaveFleetRule(ctx, "t", rule.ID, rule); err != nil {
		t.Fatal(err)
	}
	rules, err := s.FleetRules(ctx, "t", alarm.RulePageFilter{})
	if err != nil || len(rules) != 1 {
		t.Fatalf("rules: %v %v", rules, err)
	}
	rule.ID = rules[0].ID
	if _, err := s.db.Exec(`INSERT INTO fleet_alarms(tenant_id,device_id,rule_id,opened_at) VALUES('t','d',$1,now())`, rule.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO fleet_alarm_state(rule_id,tenant_id,device_id,since,last_sample) VALUES($1,'t','d',now(),now())`, rule.ID); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []alarm.Rule{
		{ProductID: rule.ProductID, Metric: "soc", Direction: "above", Threshold: 100, DurationSec: 1},
		{ProductID: rule.ProductID, Metric: "soc", Direction: "below", Threshold: 0, DurationSec: 1},
	} {
		if err := s.SaveFleetRule(ctx, "t", rule.ID, invalid); !errors.Is(err, contracts.ErrInvalidPayload) {
			t.Fatalf("unreachable rule: %v", err)
		}
	}
	var intact bool
	if err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM fleet_alarm_state s JOIN fleet_alarms a USING(rule_id) JOIN fleet_rules r ON r.id=s.rule_id
 WHERE s.rule_id=$1 AND a.retired_at IS NULL AND r.disabled_at IS NULL)`, rule.ID).Scan(&intact); err != nil || !intact {
		t.Fatalf("rule replacement disturbed active alarm: %v", err)
	}
	rule.Threshold = 80
	if err := s.SaveFleetRule(ctx, "t", rule.ID, rule); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveFleetRule(ctx, "t", rule.ID, rule); !errors.Is(err, contracts.ErrConfigConflict) {
		t.Fatalf("stale replacement: %v", err)
	}
	rules, err = s.FleetRules(ctx, "t", alarm.RulePageFilter{})
	if err != nil || len(rules) != 1 || rules[0].ID == rule.ID || rules[0].Threshold != 80 {
		t.Fatalf("active: %+v %v", rules, err)
	}
	alarms, err := s.FleetAlarms(ctx, "t", 0, 0)
	if err != nil || len(alarms) != 1 || alarms[0].Rule.Threshold != 60 || alarms[0].Retired == nil {
		t.Fatalf("history: %+v %v", alarms, err)
	}
	var count int
	if err := s.db.QueryRow(`SELECT count(*) FROM fleet_alarm_state WHERE rule_id=$1`, rule.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("stale timers=%d err=%v", count, err)
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM fleet_webhook_outbox WHERE event='rule_replaced'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("outbox: %d %v", count, err)
	}
}

func TestOfflineGraceAfterAccessIsRestored(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	const secret = "example-local-device-secret"
	if err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: "disabled", ProductID: productmodel.VehicleProduct, SiteID: "depot", Secret: secret}, {DeviceID: "revoked", ProductID: productmodel.VehicleProduct, SiteID: "depot", Secret: secret}}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.VehicleProduct, Metric: "offline", DurationSec: 60}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE devices SET created_at=now()-interval '1 hour'; UPDATE fleet_rules SET created_at=now()-interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id              string
		disable, enable inventory.Update
	}{
		{"disabled", inventory.Update{Lifecycle: "disabled"}, inventory.Update{Lifecycle: "active"}},
		{"revoked", inventory.Update{Revoke: true}, inventory.Update{Secret: secret}},
	} {
		if err := updateCurrentDevice(ctx, store, "t", tc.id, tc.disable); err != nil {
			t.Fatal(err)
		}
		if err := updateCurrentDevice(ctx, store, "t", tc.id, tc.enable); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int) {
		t.Helper()
		if err := store.EvaluateFleetOffline(ctx, nil); err != nil {
			t.Fatal(err)
		}
		alarms, err := store.FleetAlarms(ctx, "t", 0, 0)
		if err != nil || len(alarms) != want {
			t.Fatalf("alarms=%v want=%d err=%v", alarms, want, err)
		}
	}
	check(0)
	if _, err := store.db.Exec(`UPDATE devices SET reactivated_at=now()-interval '61 seconds' WHERE reactivated_at IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	check(2)
}

func TestFleetImportAndRotationUseDeviceSecretBounds(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	short := strings.Repeat("密", 5)
	registration := inventory.Registration{DeviceID: "meter", ProductID: "p", SiteID: "station", Secret: short}
	if err := s.ImportFleetDevices(ctx, "t", []inventory.Registration{registration}); !errors.Is(err, contracts.ErrInvalidPayload) {
		t.Fatalf("15-byte import: %v", err)
	}
	registration.Secret = short + "a"
	if err := s.ImportFleetDevices(ctx, "t", []inventory.Registration{registration}); err != nil {
		t.Fatal(err)
	}
	if err := updateCurrentDevice(ctx, s, "t", "meter", inventory.Update{Secret: short}); !errors.Is(err, contracts.ErrInvalidPayload) {
		t.Fatalf("15-byte rotation: %v", err)
	}
	check := func(secret string, want bool) {
		t.Helper()
		got, err := s.AuthenticateDeviceContext(ctx, "t", "meter", secret)
		if err != nil || got != want {
			t.Fatalf("authentication of %d bytes: %t %v", len(secret), got, err)
		}
	}
	check(registration.Secret, true)
	check(short, false)
	if err := updateCurrentDevice(ctx, s, "t", "meter", inventory.Update{Secret: short + "b"}); err != nil {
		t.Fatal(err)
	}
	check(short+"b", true)
	check(registration.Secret, false)
}

func TestThresholdDurationRestartsAfterAccessWithdrawal(t *testing.T) {
	const secret = "example-local-device-secret"
	for _, tc := range []struct {
		name              string
		withdraw, restore inventory.Update
	}{
		{"disabled", inventory.Update{Lifecycle: "disabled"}, inventory.Update{Lifecycle: "active"}},
		{"revoked", inventory.Update{Revoke: true}, inventory.Update{Secret: secret}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := isolatedPostgresStore(t), t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(s.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "site", Secret: secret}}))
			must(s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "soc", Threshold: 75, Direction: "above", DurationSec: 3}))
			var start time.Time
			must(s.db.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&start))
			sample := func(id string, ms int, version int64, payload string) {
				t.Helper()
				at := start.Add(time.Duration(ms) * time.Millisecond)
				_, err := s.RestoreTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: "battery", MsgID: id, Type: "telemetry", Version: "v1", Ts: at.UnixMilli(), ReceivedAt: at, ActivationVersion: version, Payload: []byte(payload)})
				must(err)
			}
			check := func(want int, recovered bool) {
				t.Helper()
				alarms, err := s.FleetAlarms(ctx, "t", 0, 0)
				must(err)
				if len(alarms) != want || want > 0 && (alarms[0].Retired != nil || (alarms[0].Recovered != nil) != recovered) {
					t.Fatalf("want %d alarms, recovered=%t, got %+v", want, recovered, alarms)
				}
			}
			const high = `{"soc":90}`
			sample("first", 0, 0, high)
			sample("pending", 1650, 0, high)
			check(0, false)
			must(updateCurrentDevice(ctx, s, "t", "battery", tc.withdraw))
			must(updateCurrentDevice(ctx, s, "t", "battery", tc.restore))
			sample("resumed", 3150, 1, high)
			check(0, false)
			sample("almost", 6149, 1, high)
			check(0, false)
			sample("due", 6150, 1, high)
			check(1, false)
			// An open alarm survives another withdrawal until a normal sample recovers it.
			must(updateCurrentDevice(ctx, s, "t", "battery", tc.withdraw))
			check(1, false)
			must(updateCurrentDevice(ctx, s, "t", "battery", tc.restore))
			sample("still-high", 7000, 2, high)
			check(1, false)
			sample("normal", 8000, 2, `{"soc":70}`)
			check(1, true)
		})
	}
}

func TestDelayedReceiptCorrectsOfflineAlarm(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if err := s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "offline", DurationSec: 60}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE fleet_rules SET created_at=now()-interval '3 minutes';
	INSERT INTO devices(tenant_id,device_id,product_id,model_version,secret_hash,created_at)
	VALUES('t','sensor','energy-storage',1,'test',now()-interval '70 seconds')`); err != nil {
		t.Fatal(err)
	}
	if err := s.EvaluateFleetOffline(ctx, nil); err != nil {
		t.Fatal(err)
	}
	var now time.Time
	if err := s.db.QueryRow("SELECT statement_timestamp()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id                  string
		age                 int
		backfill, corrected bool
	}{
		{"stale", 65, false, false}, {"history", 15, true, false}, {"delayed", 15, false, true}, {"older", 18, false, true},
	} {
		at := now.Add(-time.Duration(tc.age) * time.Second)
		_, err := s.RestoreTelemetryContext(ctx, telemetry.Record{MsgID: tc.id, TenantID: "t", DeviceID: "sensor", Type: "telemetry", Version: "v1", ReceivedAt: at, Ts: at.UnixMilli(), Payload: json.RawMessage(`{"soc":50}`), Backfill: tc.backfill})
		if err != nil {
			t.Fatal(err)
		}
		alarms, err := s.FleetAlarms(ctx, "t", 0, 0)
		if err != nil || len(alarms) != 1 || (alarms[0].Recovered != nil) != tc.corrected {
			t.Fatalf("%s alarms=%+v err=%v", tc.id, alarms, err)
		}
		if tc.corrected && alarms[0].Recovered.Before(alarms[0].Opened) {
			t.Fatal("backdated correction")
		}
	}
	var count int
	if err := s.db.QueryRow(`SELECT count(*) FROM fleet_webhook_outbox WHERE event='recovered' AND body->>'reason'='delayed_telemetry'`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}

func TestModelRejectsUnderflowBeforeHistoryAndForecast(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if err := s.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "site", Secret: "example-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	var at time.Time
	if err := s.db.QueryRow("SELECT statement_timestamp()").Scan(&at); err != nil {
		t.Fatal(err)
	}
	write := func(id, body string) error {
		_, err := s.RestoreTelemetryContext(ctx, telemetry.Record{MsgID: id, TenantID: "t", DeviceID: "battery", Type: "telemetry", Version: "v1", ReceivedAt: at, Ts: at.UnixMilli(), Payload: json.RawMessage(body)})
		return err
	}
	if err := write("underflow", `{"soc":1e-400}`); !errors.Is(err, telemetry.ErrRejected) {
		t.Fatal(err)
	}
	var rejected int
	if err := s.db.QueryRow("SELECT count(*) FROM telemetry_rejections WHERE msg_id='underflow'").Scan(&rejected); err != nil || rejected != 1 {
		t.Fatal(rejected, err)
	}
	if err := write("normal", `{"soc":35}`); err != nil {
		t.Fatal(err)
	}
	from, to := at.Add(-time.Minute), at.Add(time.Minute)
	points, _, err := s.FleetHistory(ctx, "t", "battery", "soc", from, to, false)
	if err != nil || len(points) != 1 || points[0].Count != 1 || points[0].Value != 35 {
		t.Fatal(points, err)
	}
	values, err := s.InsightSeries(ctx, insight.Key{Tenant: "t", Device: "battery", Metric: "soc"}, from, to, to, 2*time.Minute)
	if err != nil || len(values) != 1 || values[0] == nil || *values[0] != 35 {
		t.Fatal(values, err)
	}
}

func TestDelayedBreachBridgesGap(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if err := s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "soc", Threshold: 75, Direction: "above", DurationSec: 10}); err != nil {
		t.Fatal(err)
	}
	for device, order := range map[string][]int{"ordered": {0, 6, 11, 12}, "late": {0, 11, 6, 12}, "reverse": {12, 11, 6, 0}} {
		if err := s.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: device, ProductID: productmodel.StorageProduct, SiteID: "site", Secret: "example-local-device-secret"}}); err != nil {
			t.Fatal(err)
		}
		var start time.Time
		if err := s.db.QueryRow("SELECT clock_timestamp()").Scan(&start); err != nil {
			t.Fatal(err)
		}
		for _, sec := range order {
			at := start.Add(time.Duration(sec) * time.Second)
			if _, err := s.RestoreTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: device, MsgID: at.Format("150405"), Type: "telemetry", Version: "v1", Ts: at.UnixMilli(), ReceivedAt: at, Payload: []byte(`{"soc":90}`)}); err != nil {
				t.Fatal(err)
			}
		}
		var count int
		if err := s.db.QueryRow("SELECT count(*) FROM fleet_alarms WHERE device_id=$1 AND recovered_at IS NULL", device).Scan(&count); err != nil || count != 1 {
			t.Fatalf("%s alarms=%d err=%v", device, count, err)
		}
	}
}

func TestDelayedNormalSplitsBreachAndBackfillOnlyAffectsHistory(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "site", Secret: "example-local-device-secret"}}))
	must(s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "soc", Threshold: 75, Direction: "above", DurationSec: 3}))
	var start time.Time
	must(s.db.QueryRow("SELECT clock_timestamp()").Scan(&start))
	sample := func(id string, sec int, payload string, backfill bool) {
		at := start.Add(time.Duration(sec) * time.Second)
		_, err := s.RestoreTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: "battery", MsgID: id, Type: "telemetry", Version: "v1", Ts: at.UnixMilli(), ReceivedAt: at, Payload: []byte(payload), Backfill: backfill})
		must(err)
	}
	const high = `{"soc":90}`
	sample("a", 0, high, false)
	sample("b", 2, high, false)
	sample("c", 1, `{"soc":60}`, false)
	sample("d", 3, high, false)
	alarms, err := s.FleetAlarms(ctx, "t", 0, 0)
	must(err)
	if len(alarms) != 0 {
		t.Fatal("false alarm", alarms)
	}
	sample("history", 4, `{"soc":10}`, true)
	sample("e", 5, high, false)
	alarms, err = s.FleetAlarms(ctx, "t", 0, 0)
	must(err)
	if len(alarms) != 1 {
		t.Fatal("breach did not restart", alarms)
	}
	for _, live := range []bool{true, false} {
		points, _, err := s.FleetHistory(ctx, "t", "battery", "soc", start.Add(3500*time.Millisecond), start.Add(6*time.Second), live)
		must(err)
		if len(points) != 1 || live && (points[0].Value != 90 || points[0].Count != 1) || !live && (points[0].Value != 50 || points[0].Count != 2) {
			t.Fatal(live, points)
		}
	}
}

func updateCurrentDevice(ctx context.Context, s *PostgresStore, tenant, id string, update inventory.Update) error {
	d, err := s.FleetDevice(ctx, tenant, id)
	if err != nil {
		return err
	}
	update.Revision = d.Revision
	return s.UpdateFleetDevice(ctx, tenant, id, update)
}

func TestDeviceRevisionProtectsLifecycleAndSite(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	before, err := s.FleetDevice(ctx, "t", "d")
	if err != nil {
		t.Fatal(err)
	}
	site := "north"
	if err = s.UpdateFleetDevice(ctx, "t", "d", inventory.Update{Revision: before.Revision, SiteID: &site}); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []inventory.Update{{Lifecycle: "retired"}, {Revoke: true}, {Secret: "another-test-secret"}, {SiteID: &site}} {
		stale.Revision = before.Revision
		if err = s.UpdateFleetDevice(ctx, "t", "d", stale); !errors.Is(err, contracts.ErrConfigConflict) {
			t.Fatal(err)
		}
	}
	now, err := s.FleetDevice(ctx, "t", "d")
	if err != nil || now.Revision != before.Revision+1 || now.Revoked || now.SiteID != site || now.Lifecycle != "active" {
		t.Fatal(now, err)
	}
}

func TestReverseFleetImportsPreserveCredentials(t *testing.T) {
	s := isolatedPostgresStore(t)
	a := inventory.Registration{DeviceID: "a", ProductID: "p", SiteID: "west", Secret: "unique-secret-for-a"}
	b := inventory.Registration{DeviceID: "b", ProductID: "p", SiteID: "west", Secret: "unique-secret-for-b"}
	ctx := t.Context()
	results := make(chan error, 2)
	for _, batch := range [][]inventory.Registration{{a, b}, {b, a}} {
		go func() { results <- s.ImportFleetDevices(ctx, "t", batch) }()
	}
	conflicts := 0
	for range 2 {
		err := <-results
		if errors.Is(err, contracts.ErrAlreadyExists) {
			conflicts++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if conflicts != 1 {
		t.Fatal(conflicts)
	}
	for _, d := range []inventory.Registration{a, b} {
		if ok, err := s.AuthenticateDeviceContext(ctx, "t", d.DeviceID, d.Secret); err != nil || !ok {
			t.Fatal(d.DeviceID, err)
		}
	}
}

func TestFailedCommandRevocationRollsBackRetirement(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "rollback", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec(`ALTER TABLE command_events ADD CONSTRAINT block_failed_event CHECK(event_type <> 'failed')`); err != nil {
		t.Fatal(err)
	}
	before, err := s.FleetDevice(ctx, "t", "d")
	if err != nil {
		t.Fatal(err)
	}
	err = s.UpdateFleetDevice(ctx, "t", "d", inventory.Update{Revision: before.Revision, Lifecycle: "retired"})
	if err == nil || !strings.Contains(err.Error(), "block_failed_event") {
		t.Fatalf("expected command event constraint failure, got %v", err)
	}
	after, err := s.FleetDevice(ctx, "t", "d")
	if err != nil || after.Revision != before.Revision || after.Lifecycle != before.Lifecycle || after.Revoked {
		t.Fatal(after, err)
	}
	record, err := s.GetCommandContext(ctx, cmd.ID)
	if err != nil || record.Status != contracts.CommandStatusCreated {
		t.Fatal(record, err)
	}
}

func TestRegistrationRollsBackOnOfflineStateFailure(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.db.Exec(`ALTER TABLE device_state ADD CONSTRAINT block_initial_state CHECK(device_id <> 'z')`); err != nil {
		t.Fatal(err)
	}
	const secret = "registration-test-secret"
	_, err := s.CreateDeviceContext(ctx, inventory.Device{TenantID: "t", DeviceID: "z", ProductID: "p", Secret: secret})
	if err == nil || !strings.Contains(err.Error(), "block_initial_state") {
		t.Fatalf("single registration: %v", err)
	}
	err = s.ImportFleetDevices(ctx, "t", []inventory.Registration{
		{DeviceID: "a", ProductID: "p", SiteID: "west", Secret: secret},
		{DeviceID: "z", ProductID: "p", SiteID: "west", Secret: secret},
	})
	if err == nil || !strings.Contains(err.Error(), "block_initial_state") {
		t.Fatalf("batch registration: %v", err)
	}
	for _, id := range []string{"a", "z"} {
		if _, err := s.GetDeviceContext(ctx, "t", id); !errors.Is(err, contracts.ErrNotFound) {
			t.Fatalf("device %s after rollback: %v", id, err)
		}
	}
}
