package platform

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/objectstore"
	"iot/internal/telemetry"
)

type failingSink struct{}

func (failingSink) Archive(context.Context, string, *os.File, string, int64) error {
	return errors.New("object verification failed")
}

func TestVerifiedArchiveRetainsOnlyReceipt(t *testing.T) {
	if os.Getenv("IOT_TEST_LOCAL_S3") != "1" {
		t.Skip("requires isolated S3")
	}
	ctx := t.Context()
	s := isolatedPostgresStore(t)
	sink, err := objectstore.OpenArchive()
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written,tdengine_rejection)
 SELECT 't','d',id,1,'telemetry','1','{"soc":50}',now()-interval '40 days',done,reason
 FROM (VALUES ('old',true,NULL),('pending',false,NULL),('bad',false,'invalid_field')) v(id,done,reason)`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = telemetry.ArchiveBatch(ctx, s.db, failingSink{}, 30); err == nil {
		t.Fatal("evicted without verification")
	}
	n, err := telemetry.ArchiveBatch(ctx, s.db, sink, 30)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err = telemetry.ArchiveBatch(ctx, s.db, sink, 30); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	var left int
	if err = s.db.QueryRow("SELECT count(*) FROM telemetry_records").Scan(&left); err != nil || left != 2 {
		t.Fatal(left, err)
	}
	var key string
	if err = s.db.QueryRow("SELECT object_key FROM telemetry_archives").Scan(&key); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err = sink.Restore(ctx, key, &b); err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(&b)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(gz)
	gz.Close()
	if err != nil || !strings.Contains(string(data), `"soc": 50`) {
		t.Fatal(string(data), err)
	}
	ack, err := s.TelemetryReceipts(ctx, "t", "d", []string{"old"})
	if err != nil || len(ack.MessageIDs) != 1 {
		t.Fatal(ack, err)
	}
	_, err = s.RestoreTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "old", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "1", ReceivedAt: time.Now(), Payload: []byte("{}")})
	if !errors.Is(err, telemetry.ErrDuplicate) {
		t.Fatal(err)
	}

	if err = telemetry.Maintain(ctx, s.db, 35, 2); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM telemetry_receipts").Scan(&left); err != nil || left != 2 {
		t.Fatal(left, err)
	}
}

func TestHistorySurvivesVerifiedRawEviction(t *testing.T) {
	if os.Getenv("IOT_TEST_LOCAL_S3") != "1" {
		t.Skip("requires isolated S3")
	}
	ctx := t.Context()
	s := isolatedPostgresStore(t)
	w := shortRetentionWriter(t)
	s.AttachHistory(w)
	sink, err := objectstore.OpenArchive()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE devices SET product_id='energy-storage',model_version=1 WHERE tenant_id='t' AND device_id='d'"); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Minute).Add(-3 * time.Minute)
	for i, raw := range []string{`{"soc":40}`, `{"soc":60}`} {
		at := start.Add(time.Duration(i) * time.Minute)
		_, err = s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: []string{"first", "second"}[i], Ts: at.UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(raw)})
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func() {
		t.Helper()
		points, _, err := s.FleetHistory(ctx, "t", "d", "soc", start, start.Add(2*time.Minute), false)
		if err != nil || len(points) != 2 || points[0].Value != 40 || points[1].Value != 60 || !points[1].At.Equal(start.Add(time.Minute)) {
			t.Fatalf("points=%v err=%v", points, err)
		}
	}
	check() // incomplete projection uses online rows
	rows, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, nil, 10)
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	worker := &Worker{store: s, tdengine: w}
	if !worker.compensateTelemetryRows(ctx, rows, s) {
		t.Fatal("compensation failed")
	}
	check()
	// Advance the receipt age independently of the test TDengine's short KEEP.
	if _, err = s.db.Exec("UPDATE telemetry_records SET received_at=received_at-interval '40 days'; UPDATE telemetry_receipts SET received_at=received_at-interval '40 days'"); err != nil {
		t.Fatal(err)
	}
	n, err := telemetry.ArchiveBatch(ctx, s.db, sink, 30)
	if err != nil || n != 2 {
		t.Fatal(n, err)
	}
	check() // no raw rows remain
	if entries, err := s.ListTelemetryArchives(ctx, "other", ""); err != nil || len(entries) > 0 {
		t.Fatal(entries, err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.FleetHistory(ctx, "t", "d", "soc", start, start.Add(2*time.Minute), false); err == nil {
		t.Fatal("silent partial history during outage")
	}
}
