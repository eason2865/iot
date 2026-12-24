package pgstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/fleetwire"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
)

func TestPublishedProductModelDrivesTelemetryAndAlarms(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	const tenant = "t"
	const product = "field-fleet-terminal"

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	model := productmodel.Model{ID: product, Label: "Vehicle terminal", Version: 1, Metrics: []productmodel.Metric{
		{Key: "speedKmh", Label: "Speed", Unit: "km/h", Min: 0, Max: 100},
	}}
	must(store.PublishProductModel(ctx, tenant, model))
	must(store.PublishProductModel(ctx, tenant, model))
	conflict := model
	conflict.Label = "Conflicting definition"
	if err := store.PublishProductModel(ctx, tenant, conflict); !errors.Is(err, contracts.ErrConfigConflict) {
		t.Fatalf("replaced immutable version: %v", err)
	}
	_, err := store.CreateTenantContext(ctx, device.Tenant{ID: "other", Name: "Other tenant"})
	must(err)
	other, err := store.ListProductModels(ctx, "other", "", "", 0)
	must(err)
	for _, item := range other {
		if item.ID == product {
			t.Fatal("published product leaked across tenants")
		}
	}
	must(store.ImportFleetDevices(ctx, tenant, []device.Registration{
		{DeviceID: "terminal-mqtt", ProductID: product, SiteID: "depot", Secret: "local-example-secret"},
		{DeviceID: "terminal-edge", ProductID: product, SiteID: "depot", Secret: "local-example-secret"},
	}))
	must(store.SetDeviceAccess(ctx, tenant, "terminal-edge", contracts.AccessProfile{
		ProductID: product, Protocol: contracts.ProtocolModbusTCP, UnitID: 1,
		Registers: []contracts.RegisterMapping{{Metric: "speedKmh", Table: "input", Encoding: "uint16", Scale: 0.1}},
	}))
	_, err = store.FleetShadow(ctx, tenant, "terminal-mqtt")
	must(err)
	err = store.SetDesiredShadow(ctx, tenant, "terminal-edge", 0, contracts.ShadowSettings{ReportIntervalSeconds: new(int64(30))})
	if !errors.Is(err, contracts.ErrReadOnlyProtocol) {
		t.Fatalf("Modbus shadow should be read-only, got %v", err)
	}
	must(store.SaveFleetRule(ctx, tenant, 0, alarm.Rule{
		ProductID: product, ModelVersion: 1, Metric: "speedKmh", Threshold: 20, Direction: "above", DurationSec: 2,
	}))
	model.Version = 2
	model.Metrics = []productmodel.Metric{{Key: "odometerKm", Label: "Odometer", Unit: "km", Min: 0, Max: 50000}}
	must(store.PublishProductModel(ctx, tenant, model))
	_, err = store.CreateDeviceContext(ctx, device.Device{TenantID: tenant, DeviceID: "next", ProductID: product, Secret: "example-device-secret"})
	must(err)
	device, err := store.FleetDevice(ctx, tenant, "next")
	must(err)
	if device.ModelVersion != 2 {
		t.Fatalf("new device model version: %d", device.ModelVersion)
	}

	start := time.Now().UTC()
	put := func(device, id string, value int, at time.Time, backfill bool) error {
		_, err := store.RestoreTelemetryContext(ctx, telemetry.Record{
			MsgID: id, TenantID: tenant, DeviceID: device, Ts: at.UnixMilli(), ReceivedAt: at,
			Type: "telemetry", Version: "v1", Payload: []byte(fmt.Sprintf(`{"speedKmh":%d}`, value)), Backfill: backfill,
		})
		return err
	}
	must(put("terminal-edge", "offline-1", 30, start.Add(time.Second), true))
	state, err := store.GetDeviceStatusContext(ctx, tenant, "terminal-edge")
	must(err)
	if state.Online {
		t.Fatal("backfill changed current device status")
	}
	must(put("terminal-mqtt", "open-1", 30, start.Add(time.Second), false))
	must(put("terminal-mqtt", "open-2", 35, start.Add(3*time.Second), false))
	if err := put("terminal-mqtt", "open-2", 35, start.Add(4*time.Second), false); !errors.Is(err, telemetry.ErrDuplicate) {
		t.Fatalf("duplicate sample: %v", err)
	}
	must(put("terminal-mqtt", "recover", 11, start.Add(5*time.Second), false))
	alarms, err := store.FleetAlarms(ctx, tenant, 0, 0)
	must(err)
	if len(alarms) != 1 || alarms[0].Recovered == nil || alarms[0].Rule.ModelVersion != 1 || alarms[0].DeviceID != "terminal-mqtt" {
		t.Fatalf("custom product alarm lifecycle: %+v", alarms)
	}
	for id, count := range map[string]int{"terminal-mqtt": 3, "terminal-edge": 1} {
		points, field, err := store.FleetHistory(ctx, tenant, id, "speedKmh", start, start.Add(time.Minute), false)
		must(err)
		if field.Unit != "km/h" || len(points) != 1 || points[0].Count != count {
			t.Fatalf("%s measurement history: %+v, %+v", id, field, points)
		}
	}
}

func TestModelSummaryPageBoundary(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	// Built-in templates sort after this product. Newer versions sort first.
	m := productmodel.Model{ID: "alpha", Label: "Meter", Metrics: []productmodel.Metric{{Key: "x", Label: "X", Max: 1}}}
	choices := make([]string, 32)
	for i := range choices {
		choices[i] = fmt.Sprintf("option%02d%s", i, strings.Repeat("x", 40))
	}
	for i := 0; i < 32; i++ {
		m.Commands = append(m.Commands, productmodel.CommandDefinition{Name: fmt.Sprintf("capture%d", i), Parameters: []productmodel.CommandParameter{{Key: "mode", Choices: choices}}})
	}
	m.Version = 90
	body, err := json.Marshal(m)
	if err != nil || len(body) >= 64<<10 || 90*proto.Size(fleetwire.Encode(m)) <= 4<<20 {
		t.Fatal("fixture must fit individual publication and exceed total gRPC receive limit")
	}
	for version := 1; version <= 90; version++ {
		m.Version = version
		if err := s.PublishProductModel(ctx, "t", m); err != nil {
			t.Fatal(err)
		}
	}
	m.Version = 1
	if err := s.PublishProductModel(ctx, "t", m); err != nil {
		t.Fatalf("retry after newer versions were published: %v", err)
	}
	page, err := s.ListProductModels(ctx, "t", "", "", 0)
	if err != nil || len(page) != 51 || page[0].Version != 90 || page[49].Version != 41 {
		t.Fatalf("first model page: %v %v", page, err)
	}
	page, err = s.ListProductModels(ctx, "t", "", page[49].ID, page[49].Version)
	if err != nil || len(page) != 40+len(productmodel.Templates()) || page[0].Version != 40 || page[39].Version != 1 {
		t.Fatalf("second model page: %v %v", page, err)
	}
	page, err = s.ListProductModels(ctx, "t", "energy-storage", "", 0)
	if err != nil || len(page) != 1 || page[0].ID != "energy-storage" {
		t.Fatalf("exact product outside first page: %v %v", page, err)
	}
}
