package platform

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"iot/internal/contracts"
)

func TestEnergyWorkspaceLifecycle(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const secret = "example-local-device-secret"
	devices := []EnergyRegistration{
		{"battery", StorageProduct, "station-1", secret},
		{"aggregator", VPPProduct, "station-1", secret},
	}
	must(store.ImportEnergyDevices(ctx, "t", devices))
	err := store.ImportEnergyDevices(ctx, "t", []EnergyRegistration{{"partial", StorageProduct, "station-2", secret}, devices[0]})
	if !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected duplicate, got %v", err)
	}
	if _, err := store.GetDeviceContext(ctx, "t", "partial"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed batch left a device behind: %v", err)
	}
	must(store.SaveEnergyRule(ctx, "t", EnergyRule{ProductID: StorageProduct, Metric: "batteryTemperatureC", Threshold: 55, Direction: "above", DurationSec: 3}))
	must(store.SaveEnergyRule(ctx, "t", EnergyRule{ProductID: VPPProduct, Metric: "offline", DurationSec: 1}))
	// Use controlled receive timestamps to exercise the timer without sleeping.
	now := time.Now().UTC()
	if _, err := store.db.ExecContext(ctx, `UPDATE energy_rules SET created_at=now()-interval '30 seconds'`); err != nil {
		t.Fatal(err)
	}
	record := func(id, device, payload string, when time.Time) error {
		_, err := store.RestoreTelemetryContext(ctx, TelemetryRecord{MsgID: id, TenantID: "t", DeviceID: device, Type: "telemetry", Version: "v1", Ts: when.UnixMilli(), ReceivedAt: when, Payload: json.RawMessage(payload)})
		return err
	}
	if err := record("invalid", "battery", `{"soc":120}`, now); !errors.Is(err, contracts.ErrInvalidEnvelope) {
		t.Fatalf("bad point accepted: %v", err)
	}
	must(record("hot-1", "battery", `{"batteryTemperatureC":59}`, now.Add(-7*time.Second)))
	must(record("hot-2", "battery", `{"batteryTemperatureC":60}`, now.Add(-4*time.Second)))
	must(record("hot-3", "battery", `{"batteryTemperatureC":61}`, now.Add(-3*time.Second)))
	must(record("normal", "battery", `{"batteryTemperatureC":42,"availableEnergyKwh":80,"activePowerKw":12}`, now.Add(-2*time.Second)))
	if _, err := store.db.ExecContext(ctx, `UPDATE devices SET updated_at=now()-interval '30 seconds' WHERE device_id='aggregator'`); err != nil {
		t.Fatal(err)
	}
	must(store.EvaluateEnergyOffline(ctx))
	must(record("online", "aggregator", `{"availableUpKw":18,"availableDownKw":9,"activePowerKw":30}`, time.Now().UTC()))
	alarms, err := store.EnergyAlarms(ctx, "t", 0, 0)
	must(err)
	if len(alarms) != 2 || alarms[0].Rule.Metric != "offline" || alarms[0].Recovered == nil || alarms[1].Recovered == nil ||
		alarms[1].Value == nil || *alarms[1].Value != 60 {
		t.Fatalf("unexpected alarm transitions: %+v", alarms)
	}
	must(store.ConfirmEnergyAlarm(ctx, "t", alarms[1].ID, "operator", "Checked the temperature trend"))
	if err := store.ConfirmEnergyAlarm(ctx, "other", alarms[1].ID, "operator", ""); !errors.Is(err, ErrEnergyVersion) {
		t.Fatalf("cross-tenant confirmation: %v", err)
	}
	history, _, err := store.EnergyHistory(ctx, "t", "battery", "batteryTemperatureC", now.Add(-time.Minute), now, true)
	must(err)
	if len(history) != 1 || history[0].Count != 4 || history[0].Value != 55.5 {
		t.Fatalf("unexpected chart data: %+v", history)
	}
	sites, err := store.EnergySites(ctx, "t")
	must(err)
	if len(sites) != 2 || sites[0].AvailableEnergyKwh == nil || *sites[0].AvailableEnergyKwh != 80 ||
		sites[1].AvailableUpKw == nil || *sites[1].AvailableUpKw != 18 {
		t.Fatalf("unexpected separate storage / VPP totals: %+v", sites)
	}

	settings := ShadowSettings{ReportIntervalSeconds: 15}
	must(store.SaveEnergyShadow(ctx, "t", "battery", 0, settings, false))
	shadow, err := store.EnergyShadow(ctx, "t", "battery")
	must(err)
	if shadow.Version != 1 || shadow.InSync {
		t.Fatalf("expected pending state: %+v", shadow)
	}
	must(store.SaveEnergyShadow(ctx, "t", "battery", shadow.Version, settings, true))
	must(store.SaveEnergyShadow(ctx, "t", "battery", shadow.Version, settings, true))
	shadow, err = store.EnergyShadow(ctx, "t", "battery")
	must(err)
	if !shadow.InSync {
		t.Fatalf("reported revision did not sync: %+v", shadow)
	}
	if err := store.SaveEnergyShadow(ctx, "t", "battery", 0, settings, false); !errors.Is(err, ErrEnergyVersion) {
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
	hook, err := NewEnergyWebhook("t", sink.URL, signingKey)
	must(err)
	hook.client.Transport = sink.Client().Transport
	if err := store.deliverEnergyWebhook(ctx, hook); err == nil {
		t.Fatal("webhook error was not reported")
	}
	_, err = store.db.ExecContext(ctx, `UPDATE energy_webhook_outbox SET available_at=now() WHERE attempts=1`)
	must(err)
	for range 4 {
		must(store.deliverEnergyWebhook(ctx, hook))
	}
	if requests.Load() != 5 {
		t.Fatalf("expected four events and a retry, got %d requests", requests.Load())
	}

	cmd, err := store.CreateCommandWithKey(t.Context(), "t", "battery", "", nil)
	must(err)
	must(store.UpdateEnergyDevice(ctx, "t", "battery", EnergyDeviceUpdate{Revoke: true}))
	cmd, err = store.GetCommandContext(ctx, cmd.ID)
	must(err)
	if cmd.Status != contracts.CommandStatusFailed || store.AuthenticateDevice("t", "battery", secret) {
		t.Fatalf("credential revocation did not stop queued commands: %s", cmd.Status)
	}
}
