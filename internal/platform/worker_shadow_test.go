package platform

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"iot/internal/contracts"
	"iot/internal/productmodel"
)

type testDeviceShadow struct {
	FleetShadow
	saves int
}

func (s *testDeviceShadow) DeviceShadow(_ context.Context, tenant, device string) (FleetShadow, error) {
	if tenant != "site" || device != "bms" {
		return FleetShadow{}, ErrNotFound
	}
	return s.FleetShadow, nil
}

func (s *testDeviceShadow) SaveFleetShadow(_ context.Context, tenant, device string, version int64, settings ShadowSettings, reported bool) error {
	if tenant != "site" || device != "bms" || !reported || !settings.valid() {
		return contracts.ErrInvalidPayload
	}
	if version != s.Version {
		return ErrConfigConflict
	}
	s.Reported, _ = json.Marshal(settings)
	s.ReportedVersion = version
	s.InSync = string(s.Reported) == string(s.Desired)
	s.saves++
	return nil
}

func TestMQTTShadowReconciliation(t *testing.T) {
	store := &testDeviceShadow{FleetShadow: FleetShadow{Version: 2, Desired: json.RawMessage(`{"reportIntervalSeconds":30}`)}}
	w := Worker{shadow: store}
	ctx := context.Background()
	for _, tc := range []struct {
		suffix, body string
		expectedSync bool
		writes       int
	}{
		{contracts.TopicSuffixShadowGet, "{}", false, 0},
		{contracts.TopicSuffixShadowReport, `{"version":1,"settings":{"reportIntervalSeconds":60}}`, false, 0},
		{contracts.TopicSuffixShadowReport, `{"version":2,"settings":{"reportIntervalSeconds":30}}`, true, 1},
		{contracts.TopicSuffixShadowGet, "{}", true, 1},
	} {
		result, err := w.processShadow(ctx, "site", "bms", tc.suffix, []byte(tc.body))
		if err != nil || result.Version != 2 || result.InSync != tc.expectedSync || store.saves != tc.writes {
			t.Fatalf("%s: result=%+v err=%v saves=%d", tc.suffix, result, err, store.saves)
		}
	}
	for _, body := range []string{`{"deviceId":"other","version":2,"settings":{"reportIntervalSeconds":60}}`, `{"version":1,"version":2,"settings":{"reportIntervalSeconds":60}}`, `null`} {
		if _, err := w.processShadow(ctx, "site", "bms", contracts.TopicSuffixShadowReport, []byte(body)); !errors.Is(err, contracts.ErrInvalidPayload) {
			t.Fatalf("invalid report accepted: %s", body)
		}
	}
	if _, err := w.processShadow(ctx, "other", "bms", contracts.TopicSuffixShadowGet, []byte("{}")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unauthorized read: %v", err)
	}
}

func TestShadowReadChecksCurrentDeviceAccess(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	for _, id := range []string{"revoked", "disabled", "fieldbus"} {
		if err := s.ImportFleetDevices(ctx, "t", []FleetRegistration{{id, productmodel.StorageProduct, "s", "a-device-secret-for-test"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DeviceShadow(ctx, "t", id); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.UpdateFleetDevice(ctx, "t", "revoked", FleetDeviceUpdate{Revoke: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateFleetDevice(ctx, "t", "disabled", FleetDeviceUpdate{Lifecycle: "disabled"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDeviceAccess(ctx, "t", "fieldbus", contracts.AccessProfile{ProductID: productmodel.StorageProduct, Protocol: contracts.ProtocolModbusTCP, UnitID: 1, Registers: []contracts.RegisterMapping{{Metric: "soc", Table: "input", Encoding: "uint16", Scale: 1}}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"revoked", "disabled", "fieldbus"} {
		if _, err := s.DeviceShadow(ctx, "t", id); !errors.Is(err, ErrNotFound) {
			t.Errorf("device read %s: %v", id, err)
		}
		if _, err := s.FleetShadow(ctx, "t", id); err != nil {
			t.Errorf("operator read %s: %v", id, err)
		}
	}
}

func TestShadowSubscriptionsScopeTenant(t *testing.T) {
	w := Worker{shadow: &testDeviceShadow{}, tenantAllowlist: tenantAllowlist([]string{"factory-a"})}
	if got := w.shadowSubscriptions(); !slices.Equal(got, []string{"$share/iot-device-worker/tenant/factory-a/device/+/shadow-get", "$share/iot-device-worker/tenant/factory-a/device/+/shadow-report"}) {
		t.Fatal(got)
	}
}
