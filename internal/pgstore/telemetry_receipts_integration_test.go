package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/edge"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
)

func TestRejectedSampleReleasesFullEdgeQueue(t *testing.T) {
	store := isolatedPostgresStore(t)
	ctx := t.Context()
	if err := store.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "station", Secret: "example-local-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	q, err := edge.Open(t.TempDir(), []string{"t", "battery"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	bad := contracts.Envelope{MsgID: "bad", TenantID: "t", DeviceID: "battery", ProductID: productmodel.StorageProduct, Type: "telemetry", Version: "v1", Ts: time.Now().UnixMilli(), Payload: json.RawMessage(`{"soc":101}`)}
	if _, err = q.Enqueue(bad); err != nil {
		t.Fatal(err)
	}
	if _, err = store.RecordTelemetryContext(ctx, bad); !errors.Is(err, telemetry.ErrRejected) {
		t.Fatal(err)
	}
	good := bad
	good.MsgID = "good"
	good.Payload = json.RawMessage(`{"soc":50}`)
	lookup := func(ctx context.Context, rows []edge.Sample) (contracts.TelemetryReceipts, error) {
		var ids []string
		for _, r := range rows {
			ids = append(ids, r.Envelope.MsgID)
		}
		return store.TelemetryReceipts(ctx, "t", "battery", ids)
	}
	published := 0
	err = q.Sync(ctx, good, func(ctx context.Context, s edge.Sample, _ bool) error {
		if s.Envelope.MsgID != "good" {
			t.Fatalf("retried a rejected message: %s", s.Envelope.MsgID)
		}
		published++
		_, err := store.RecordTelemetryContext(ctx, s.Envelope)
		return err
	}, lookup)
	if err == nil || errors.Is(err, edge.ErrFull) || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	// A duplicate ID cannot change its terminal outcome in either direction.
	good.MsgID = "bad"
	if _, err = store.RecordTelemetryContext(ctx, good); !errors.Is(err, telemetry.ErrRejected) {
		t.Fatalf("changed rejection: %v", err)
	}
	bad.MsgID = "good"
	if _, err = store.RecordTelemetryContext(ctx, bad); !telemetry.IsDuplicate(err) {
		t.Fatalf("changed acceptance: %v", err)
	}
	receipts, err := store.TelemetryReceipts(ctx, "t", "battery", []string{"bad", "good", "missing"})
	if err != nil || len(receipts.Rejected) != 1 || receipts.Rejected["bad"] == "" || len(receipts.MessageIDs) != 1 || receipts.MessageIDs[0] != "good" {
		t.Fatalf("receipts=%+v err=%v", receipts, err)
	}
	foreign, err := store.TelemetryReceipts(ctx, "t", "other", []string{"bad", "good"})
	if err != nil || len(foreign.Rejected)+len(foreign.MessageIDs) != 0 {
		t.Fatalf("foreign receipts=%+v err=%v", foreign, err)
	}
}
