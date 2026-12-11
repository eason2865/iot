package platform

import (
	"errors"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/productmodel"
)

func TestBackfillKeepsHistoryWithoutChangingCurrentState(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if err := s.ImportFleetDevices(ctx, "t", []FleetRegistration{{"battery", productmodel.StorageProduct, "site", "example-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveFleetRule(ctx, "t", 0, FleetRule{ProductID: productmodel.StorageProduct, Metric: "soc", Direction: "above", Threshold: 75, DurationSec: 1}); err != nil {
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
		if !errors.Is(err, ErrDuplicateTelemetry) || !duplicate.Backfill {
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
	unwritten, _, err := s.ClaimUnwrittenTelemetry(ctx, time.Now().Add(time.Minute), 0, nil, 10)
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
