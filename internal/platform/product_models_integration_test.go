package platform

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/productmodel"
)

func TestPublishedProductModelDrivesTelemetryAndAlarms(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	const tenant = "t"
	const product = "field-water-meter"

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	model := productmodel.Model{ID: product, Label: "Water meter", Version: 1, Metrics: []productmodel.Metric{
		{Key: "flowLpm", Label: "Flow", Unit: "L/min", Min: 0, Max: 100},
	}}
	must(store.PublishProductModel(ctx, tenant, model))
	_, err := store.CreateTenantContext(ctx, Tenant{ID: "other", Name: "Other tenant"})
	must(err)
	other, err := store.ListProductModels(ctx, "other")
	must(err)
	for _, item := range other {
		if item.ID == product {
			t.Fatal("published product leaked across tenants")
		}
	}
	must(store.ImportFleetDevices(ctx, tenant, []FleetRegistration{
		{DeviceID: "meter-mqtt", ProductID: product, SiteID: "water", Secret: "local-example-secret"},
		{DeviceID: "meter-edge", ProductID: product, SiteID: "water", Secret: "local-example-secret"},
	}))
	must(store.SetDeviceAccess(ctx, tenant, "meter-edge", contracts.AccessProfile{
		ProductID: product, Protocol: contracts.ProtocolModbusTCP, UnitID: 1,
		Registers: []contracts.RegisterMapping{{Metric: "flowLpm", Table: "input", Encoding: "uint16", Scale: 0.1}},
	}))
	_, err = store.FleetShadow(ctx, tenant, "meter-mqtt")
	must(err)
	err = store.SetDesiredShadow(ctx, tenant, "meter-edge", 0, contracts.ShadowSettings{ReportIntervalSeconds: new(int64(30))})
	if !errors.Is(err, ErrReadOnlyProtocol) {
		t.Fatalf("Modbus shadow should be read-only, got %v", err)
	}
	must(store.SaveFleetRule(ctx, tenant, FleetRule{
		ProductID: product, ModelVersion: 1, Metric: "flowLpm", Threshold: 20, Direction: "above", DurationSec: 2,
	}))
	model.Version = 2
	model.Metrics = []productmodel.Metric{{Key: "volumeLiters", Label: "Volume", Unit: "L", Min: 0, Max: 50000}}
	must(store.PublishProductModel(ctx, tenant, model))
	_, err = store.CreateDeviceContext(ctx, Device{TenantID: tenant, DeviceID: "next", ProductID: product, Secret: "next-secret"})
	must(err)
	device, err := store.FleetDevice(ctx, tenant, "next")
	must(err)
	if device.ModelVersion != 2 {
		t.Fatalf("new device model version: %d", device.ModelVersion)
	}

	start := time.Now().UTC()
	put := func(device, id string, value int, at time.Time, backfill bool) error {
		_, err := store.RestoreTelemetryContext(ctx, TelemetryRecord{
			MsgID: id, TenantID: tenant, DeviceID: device, Ts: at.UnixMilli(), ReceivedAt: at,
			Type: "telemetry", Version: "v1", Payload: []byte(fmt.Sprintf(`{"flowLpm":%d}`, value)), Backfill: backfill,
		})
		return err
	}
	must(put("meter-edge", "offline-1", 30, start.Add(time.Second), true))
	state, err := store.GetDeviceStatusContext(ctx, tenant, "meter-edge")
	must(err)
	if state.Online {
		t.Fatal("backfill changed current device status")
	}
	must(put("meter-mqtt", "open-1", 30, start.Add(time.Second), false))
	must(put("meter-mqtt", "open-2", 35, start.Add(3*time.Second), false))
	if err := put("meter-mqtt", "open-2", 35, start.Add(4*time.Second), false); !errors.Is(err, ErrDuplicateTelemetry) {
		t.Fatalf("duplicate sample: %v", err)
	}
	must(put("meter-mqtt", "recover", 11, start.Add(5*time.Second), false))
	alarms, err := store.FleetAlarms(ctx, tenant, 0, 0)
	must(err)
	if len(alarms) != 1 || alarms[0].Recovered == nil || alarms[0].Rule.ModelVersion != 1 || alarms[0].DeviceID != "meter-mqtt" {
		t.Fatalf("custom product alarm lifecycle: %+v", alarms)
	}
	for id, count := range map[string]int{"meter-mqtt": 3, "meter-edge": 1} {
		points, field, err := store.FleetHistory(ctx, tenant, id, "flowLpm", start, start.Add(time.Minute), false)
		must(err)
		if field.Unit != "L/min" || len(points) != 1 || points[0].Count != count {
			t.Fatalf("%s measurement history: %+v, %+v", id, field, points)
		}
	}
}
