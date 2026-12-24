package pgstore

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"iot/internal/device"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
)

func TestFleetHistoryClocksBoundariesAndReplay(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	if err := store.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "site", Secret: "local-example-secret"}}); err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC().Truncate(time.Second)
	rec := telemetry.Record{TenantID: "t", DeviceID: "battery", Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":40}`), ReceivedAt: base.Add(time.Hour), Ts: base.UnixMilli()}
	for _, sample := range []struct {
		id              string
		event, received time.Duration
	}{
		{"outside", 0, 0}, {"first", time.Millisecond, 600 * time.Microsecond}, {"second", time.Millisecond, 900 * time.Microsecond},
		{"upper", 2 * time.Millisecond, 2 * time.Millisecond},
	} {
		rec.MsgID = sample.id
		rec.Ts = base.Add(sample.event).UnixMilli()
		rec.ReceivedAt = base.Add(time.Hour + sample.received)
		if _, err := store.RestoreTelemetryContext(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RestoreTelemetryContext(ctx, rec); !errors.Is(err, telemetry.ErrDuplicate) {
			t.Fatalf("replay: %v", err)
		}
	}
	for _, tc := range []struct {
		received           bool
		offset, start, end time.Duration
		want               int
	}{
		{false, 0, 500 * time.Microsecond, 1500 * time.Microsecond, 2},
		{true, time.Hour, 600 * time.Microsecond, 900 * time.Microsecond, 1},
		{true, time.Hour, 600*time.Microsecond + time.Nanosecond, 900*time.Microsecond + time.Nanosecond, 1},
	} {
		start := base.Add(tc.offset + tc.start)
		got, _, err := store.FleetHistory(ctx, "t", "battery", "soc", start, base.Add(tc.offset+tc.end), tc.received)
		if err != nil || len(got) != 1 || got[0].Value != 40 || got[0].Count != tc.want || !got[0].At.Equal(start) {
			t.Fatalf("clock %+v: %+v %v", tc, got, err)
		}
	}
}
