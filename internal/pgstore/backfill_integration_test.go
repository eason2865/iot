package pgstore

import (
	"errors"
	"testing"
	"time"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
)

func TestBackfillKeepsHistoryWithoutChangingCurrentState(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if err := s.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "site", Secret: "example-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "soc", Direction: "above", Threshold: 75, DurationSec: 1}); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Second)
	for i, id := range []string{"a", "b"} {
		env := contracts.Envelope{TenantID: "t", DeviceID: "battery", MsgID: id, Ts: start.Add(time.Duration(i) * time.Minute).UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{"soc":90,"activePowerKw":300}`), Backfill: true}
		rec, err := s.RecordTelemetryContext(ctx, env)
		if err != nil {
			t.Fatal(err)
		}
		rec.ReceivedAt = rec.ReceivedAt.Add(time.Second)
		duplicate, err := s.RestoreTelemetryContext(ctx, rec)
		if !errors.Is(err, telemetry.ErrDuplicate) || !duplicate.Backfill {
			t.Fatalf("duplicate: %+v %v", duplicate, err)
		}
	}
	points, _, err := s.FleetHistory(ctx, "t", "battery", "soc", start, start.Add(2*time.Minute), false)
	if err != nil || len(points) != 2 || points[0].Count+points[1].Count != 2 || points[0].Value != 90 {
		t.Fatalf("history %+v %v", points, err)
	}
	status, err := s.GetDeviceStatusContext(ctx, "t", "battery")
	if err != nil || status.Online || !status.LastSeenAt.IsZero() {
		t.Fatalf("backfill refreshed status: %+v %v", status, err)
	}
	sites, err := s.EnergySites(ctx, "t", "", "")
	if err != nil || len(sites) != 1 || sites[0].Metrics["activePowerKw"].Value != nil {
		t.Fatalf("backfill changed site: %+v %v", sites, err)
	}
	var states int
	if err = s.db.QueryRowContext(ctx, "SELECT count(*) FROM fleet_alarm_state WHERE device_id='battery'").Scan(&states); err != nil || states != 0 {
		t.Fatalf("backfill evaluated live alarm: %d %v", states, err)
	}
	alarms, err := s.FleetAlarms(ctx, "t", 0, 0)
	if err != nil || len(alarms) != 0 {
		t.Fatalf("alarms: %+v %v", alarms, err)
	}
	unwritten, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, nil, 10)
	if err != nil || len(unwritten) != 2 || !unwritten[0].Backfill {
		t.Fatalf("compensation: %+v %v", unwritten, err)
	}
}

func TestAccessProfileForNonEnergyProduct(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	p := contracts.AccessProfile{ProductID: "p", Protocol: contracts.ProtocolModbusTCP, UnitID: 1, Registers: []contracts.RegisterMapping{{Metric: "speedKmh", Table: "input", Encoding: "uint16", Scale: 0.01}}}
	if err := s.SetDeviceAccess(ctx, "t", "d", p); err != nil {
		t.Fatal(err)
	}
	got, err := s.DeviceAccess(ctx, "t", "d")
	if err != nil || len(got.Registers) != 1 || got.Registers[0] != p.Registers[0] {
		t.Fatalf("round trip: %+v %v", got, err)
	}
}

func TestDelayedTelemetryRespectsReactivationAndSiteTransfer(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if err := s.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: "meter", ProductID: productmodel.StorageProduct, SiteID: "east", Secret: "example-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveFleetRule(ctx, "t", 0, alarm.Rule{ProductID: productmodel.StorageProduct, Metric: "soc", Direction: "above", Threshold: 75, DurationSec: 1}); err != nil {
		t.Fatal(err)
	}
	change := func(u device.Update) {
		t.Helper()
		if err := updateCurrentDevice(ctx, s, "t", "meter", u); err != nil {
			t.Fatal(err)
		}
	}
	sample := func(id string) telemetry.Record {
		// Use the binding clock even when the database runs inside a VM.
		var now time.Time
		var version int64
		if err := s.db.QueryRowContext(ctx, "SELECT clock_timestamp(),activation_version FROM devices WHERE tenant_id='t' AND device_id='meter'").Scan(&now, &version); err != nil {
			t.Fatal(err)
		}
		return telemetry.Record{TenantID: "t", DeviceID: "meter", MsgID: id, Ts: now.UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{"activePowerKw":42,"soc":90}`), ReceivedAt: now, ActivationVersion: version}
	}
	restore := func(rec telemetry.Record) {
		t.Helper()
		if _, err := s.RestoreTelemetryContext(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	checkSite := func(site string, fresh int) {
		t.Helper()
		sites, err := s.EnergySites(ctx, "t", "", "")
		if err != nil || len(sites) != 1 || sites[0].SiteID != site {
			t.Fatalf("sites %+v: %v", sites, err)
		}
		m := sites[0].Metrics["activePowerKw"]
		if m.FreshDevices != fresh || (m.Value != nil) != (fresh == 1) {
			t.Fatalf("site %s: %+v", site, m)
		}
	}
	old := sample("old")
	change(device.Update{Lifecycle: "disabled"})
	change(device.Update{Lifecycle: "active"})
	old.ReceivedAt = old.ReceivedAt.Add(45 * time.Second)
	restore(old)
	status, err := s.GetDeviceStatusContext(ctx, "t", "meter")
	if err != nil || status.Online || !status.LastSeenAt.IsZero() {
		t.Fatalf("old sample changed status %+v: %v", status, err)
	}
	for _, table := range []string{"fleet_alarm_state", "device_metric_latest"} {
		var count int
		if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE device_id='meter'").Scan(&count); err != nil || count != 0 {
			t.Fatalf("%s: %d %v", table, count, err)
		}
	}
	checkSite("east", 0)
	restore(sample("current"))
	checkSite("east", 1)
	inFlight := sample("moving")
	west := "west"
	change(device.Update{SiteID: &west})
	checkSite("west", 0)
	restore(inFlight)
	checkSite("west", 0)
	restore(sample("arrived"))
	change(device.Update{SiteID: &west})
	checkSite("west", 1)
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM telemetry_records WHERE tenant_id='t' AND device_id='meter'").Scan(&count); err != nil || count != 4 {
		t.Fatalf("history rows=%d err=%v", count, err)
	}
	// The skewed receipt is in history but not yet due on the database clock.
	rows, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, nil, 10)
	if err != nil || len(rows) != 3 {
		t.Fatalf("eligible rows=%d err=%v", len(rows), err)
	}
	for _, row := range rows {
		if row.MsgID == "old" || row.ActivationVersion != 1 {
			t.Fatalf("unexpected receipt: %+v", row)
		}
	}
}
