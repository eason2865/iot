package pipeline

import (
	"context"
	"errors"
	"slices"
	"testing"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/productmodel"
)

type testDeviceShadow struct {
	snapshot contracts.DeviceShadow
	saves    int
}

func (s *testDeviceShadow) DeviceShadow(_ context.Context, tenant, device string) (contracts.DeviceShadow, error) {
	if tenant != "site" || device != "bms" {
		return contracts.DeviceShadow{}, contracts.ErrNotFound
	}
	return s.snapshot, nil
}

func (s *testDeviceShadow) ReportShadow(_ context.Context, tenant, device string, version int64, settings contracts.ShadowSettings) error {
	if tenant != "site" || device != "bms" || !settings.Valid() {
		return contracts.ErrInvalidPayload
	}
	if version != s.snapshot.Version {
		return contracts.ErrConfigConflict
	}
	s.snapshot.Reported = settings
	s.snapshot.ReportedVersion = version
	s.snapshot.InSync = *settings.ReportIntervalSeconds == *s.snapshot.Desired.ReportIntervalSeconds
	s.saves++
	return nil
}

func TestMQTTShadowReconciliation(t *testing.T) {
	store := &testDeviceShadow{snapshot: contracts.DeviceShadow{Version: 2, Desired: contracts.ShadowSettings{ReportIntervalSeconds: new(int64(30))}}}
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
	if _, err := w.processShadow(ctx, "other", "bms", contracts.TopicSuffixShadowGet, []byte("{}")); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("unauthorized read: %v", err)
	}
}

func TestShadowReadChecksCurrentDeviceAccess(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	for _, id := range []string{"revoked", "disabled", "fieldbus"} {
		if err := s.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: id, ProductID: productmodel.StorageProduct, SiteID: "s", Secret: "a-device-secret-for-test"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DeviceShadow(ctx, "t", id); err != nil {
			t.Fatal(err)
		}
	}
	if err := updateCurrentDevice(ctx, s, "t", "revoked", device.Update{Revoke: true}); err != nil {
		t.Fatal(err)
	}
	if err := updateCurrentDevice(ctx, s, "t", "disabled", device.Update{Lifecycle: "disabled"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDeviceAccess(ctx, "t", "fieldbus", contracts.AccessProfile{ProductID: productmodel.StorageProduct, Protocol: contracts.ProtocolModbusTCP, UnitID: 1, Registers: []contracts.RegisterMapping{{Metric: "soc", Table: "input", Encoding: "uint16", Scale: 1}}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"revoked", "disabled", "fieldbus"} {
		if _, err := s.DeviceShadow(ctx, "t", id); !errors.Is(err, contracts.ErrNotFound) {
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
