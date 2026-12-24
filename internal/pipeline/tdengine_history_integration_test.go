package pipeline

import (
	"testing"
	"time"

	insight "iot/internal/insights/domain"
	"iot/internal/telemetry"
)

func TestMeasurementRoundTrip(t *testing.T) {
	w := shortRetentionWriter(t)
	start := time.Now().UTC().Truncate(time.Minute)
	for i, id := range []string{"a", "b", "b"} {
		n := min(i, 1)
		rec := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: id, Ts: start.UnixMilli(), ReceivedAt: start.Add(time.Duration(n) * time.Second), Type: "telemetry", Version: "v1", ModelVersion: 2, ReceiptID: int64(n + 1), Measurements: map[string]float64{"speedKmh": float64(10 + n*20), "fuelLevelPct": 50}, Payload: []byte("{}")}
		if err := w.WriteTelemetry(rec); err != nil {
			t.Fatal(err)
		}
	}
	for _, known := range []time.Time{time.Time{}, start.Add(time.Millisecond)} {
		pts, err := w.Series(t.Context(), "t", "d", "speedKmh", start, start.Add(time.Minute), known, time.Minute)
		if err != nil || len(pts) != 1 || known.IsZero() && (pts[0].Value != 20 || pts[0].Count != 2) || !known.IsZero() && pts[0].Value != 10 {
			t.Fatalf("series=%v err=%v", pts, err)
		}
	}
	var items []insight.VehicleSample
	err := w.Vehicle(t.Context(), "t", "d", start, start.Add(time.Minute), []string{"speedKmh", "fuelLevelPct"}, func(v insight.VehicleSample) { items = append(items, v) })
	if err != nil || len(items) != 1 || *items[0].Speed != 30 || *items[0].Fuel != 50 {
		t.Fatal(items, err)
	}
}
