package pipeline

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"database/sql"
	"iot/internal/contracts"
	insight "iot/internal/insights/domain"
	"iot/internal/objectstore"
	"iot/internal/telemetry"
	"iot/internal/telemetry/application"
	"iot/internal/telemetry/archive"
	telemetrypg "iot/internal/telemetry/postgres"
)

type failingSink struct{}

func (failingSink) Archive(context.Context, string, io.ReadSeeker, string, int64) error {
	return errors.New("object verification failed")
}

func testArchiveStore(t testing.TB) *objectstore.Store {
	t.Helper()
	if os.Getenv("IOT_TEST_LOCAL_S3") != "1" {
		t.Skip("requires isolated S3")
	}
	sink, err := objectstore.OpenArchive()
	if err != nil {
		t.Fatal(err)
	}
	if err = sink.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	return sink
}

func TestVerifiedArchiveRetainsOnlyReceipt(t *testing.T) {
	ctx := t.Context()
	sink := testArchiveStore(t)
	t.Run("replay after receipt expiry", func(t *testing.T) {
		testArchiveReplay(t, sink)
	})
	s := isolatedPostgresStore(t)
	_, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written,tdengine_rejection)
 SELECT 't','d',id,1,'telemetry','1','{"soc":50}',now()-interval '40 days',done,reason
 FROM (VALUES ('old',true,NULL),('pending',false,NULL),('bad',false,'invalid_field')) v(id,done,reason)`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = telemetrypg.ArchiveBatch(ctx, s.db, failingSink{}, 30); err == nil {
		t.Fatal("evicted without verification")
	}
	allowRetry(t, s)
	n, err := telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err = telemetrypg.ArchiveBatch(ctx, s.db, sink, 30); err != nil || n != 0 {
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
	out := filepath.Join(t.TempDir(), "restored.jsonl.gz")
	if err = telemetrypg.RestoreArchive(ctx, s.db, sink, "t", key, out); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE telemetry_archives SET sha256=repeat('0',64)"); err != nil {
		t.Fatal(err)
	}
	if err = telemetrypg.RestoreArchive(ctx, s.db, sink, "t", key, out+".bad"); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("corrupt digest: %v", err)
	}
	if _, err = os.Stat(out + ".bad"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("published unverified download")
	}
	gz, err := gzip.NewReader(bytes.NewReader(content))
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

	if err = telemetrypg.ExpireHistory(ctx, s.db, 30, 35, 2); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM telemetry_receipts").Scan(&left); err != nil || left != 2 {
		t.Fatal(left, err)
	}
}

func TestArchiveReplayAfterReceiptExpiry(t *testing.T) {
	testArchiveReplay(t, verifiedSink{})
}

func testArchiveReplay(t *testing.T, sink archive.Sink) {
	t.Helper()
	ctx, s := t.Context(), isolatedPostgresStore(t)
	at := time.Now().UTC().Add(-40 * 24 * time.Hour).Truncate(time.Microsecond)
	rec := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "historical", Ts: at.UnixMilli(),
		Type: "temp", Version: "v1", Payload: []byte(`{"temperature":20}`), Backfill: true, ReceivedAt: at}
	for i := range 3 {
		stored, err := s.RestoreTelemetryContext(ctx, rec)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.MarkTelemetryTDengineWrittenContext(ctx, stored); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			// Even a verified object cannot authorize eviction under a conflicting manifest.
			if _, err := s.db.Exec(`UPDATE telemetry_archives SET samples=samples+1`); err != nil {
				t.Fatal(err)
			}
			n, err := telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
			if n != 0 || !errors.Is(err, archive.ErrTenantData) {
				t.Fatalf("manifest mismatch: %d %v", n, err)
			}
			if _, err = telemetrypg.ReadReceipt(ctx, s.db, rec); err != nil {
				t.Fatalf("lost original on metadata mismatch: %v", err)
			}
			if _, err = s.db.Exec(`UPDATE telemetry_archives SET samples=samples-1`); err != nil {
				t.Fatal(err)
			}
			allowRetry(t, s)
		}
		n, err := telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
		if n != 1 || err != nil {
			t.Fatalf("archive %d: removed=%d err=%v", i, n, err)
		}
		var consistent bool
		err = s.db.QueryRow(`SELECT objects=1 AND samples=1 AND bytes=(SELECT bytes FROM telemetry_archives)
 AND NOT EXISTS (SELECT 1 FROM telemetry_archive_failures) AND NOT EXISTS (SELECT 1 FROM telemetry_records)
 AND (SELECT archived_at IS NOT NULL FROM telemetry_receipts) FROM telemetry_archive_status`).Scan(&consistent)
		if err != nil || !consistent {
			t.Fatalf("archive %d: counters or receipts diverged: %v", i, err)
		}
		if err := telemetrypg.ExpireHistory(ctx, s.db, 30, 35, 1); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHistorySurvivesVerifiedRawEviction(t *testing.T) {
	ctx := t.Context()
	sink := testArchiveStore(t)
	s := isolatedPostgresStore(t)
	w := shortRetentionWriter(t)
	s.AttachHistory(w)
	var err error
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
	n, err := telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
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

type verifiedSink struct{}

func (verifiedSink) Archive(context.Context, string, io.ReadSeeker, string, int64) error { return nil }

func TestArchiveCoverageIsDeviceScoped(t *testing.T) {
	ctx := t.Context()
	s := isolatedPostgresStore(t)
	var start time.Time
	if err := s.db.QueryRow("SELECT date_trunc('day', now(), 'UTC') - interval '40 days'").Scan(&start); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE devices SET product_id='energy-storage', model_version=1"); err != nil {
		t.Fatal(err)
	}
	// One object contains A and a later sample of D. D's pending row overlaps
	// A on both clocks. B is a backfill and never part of live alarm evidence.
	_, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written,backfill)
 SELECT 't',device,msg,$1::bigint+delay_ms,'telemetry','1','{"soc":60,"speedKmh":12}',
        $2::timestamptz + delay_ms * interval '1 millisecond',done,is_backfill
 FROM (VALUES ('a','archived',0,true,false),('d','pending',0,false,false),
              ('d','later',60000,true,false),('b','backfill',0,true,true)) v(device,msg,delay_ms,done,is_backfill)`, start.UnixMilli(), start)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = telemetrypg.ArchiveBatch(ctx, s.db, failingSink{}, 30); err == nil {
		t.Fatal("archive failure ignored")
	}
	end := start.Add(time.Minute)
	check := func(received bool) {
		t.Helper()
		points, _, err := s.FleetHistory(ctx, "t", "d", "soc", start, end, received)
		if err != nil || len(points) != 1 || points[0].Value != 60 {
			t.Fatalf("received=%t: points=%v err=%v", received, points, err)
		}
	}
	check(false)
	allowRetry(t, s)
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if err := telemetrypg.ExpireHistory(ctx, s.db, 30, 35, 1); err != nil {
		t.Fatal(err)
	}
	check(false)
	check(true)
	if err := telemetrypg.CheckRawCoverage(ctx, s.db, "t", "b", start, end, true); err != nil {
		t.Fatalf("backfill blocked live evidence: %v", err)
	}
	if err := telemetrypg.CheckRawCoverage(ctx, s.db, "t", "b", start, end, false); err == nil {
		t.Fatal("backfill missing from event coverage")
	}
	if err := telemetrypg.CheckRawCoverage(ctx, s.db, "other", "a", start, end, false); err != nil {
		t.Fatalf("other tenant blocked: %v", err)
	}
	key := insight.Key{Tenant: "t", Device: "d", Metric: "soc"}
	if pts, err := s.InsightSeries(ctx, key, start, end, end, time.Minute); err != nil || len(pts) != 1 || pts[0] == nil || *pts[0] != 60 {
		t.Fatal(pts, err)
	}
	var speed float64
	if err := s.ReadVehicleSamples(ctx, "t", "d", start, end, []string{"speedKmh"}, func(v insight.VehicleSample) { speed = *v.Speed }); err != nil || speed != 12 {
		t.Fatal(speed, err)
	}
	for _, received := range []bool{true, false} {
		if pts, _, err := s.FleetHistory(ctx, "t", "d", "soc", start, end.Add(time.Second), received); err == nil || pts != nil {
			t.Fatalf("partial results returned after receipt expiry: %v", pts)
		}
	}
}

func TestPartitionPreparationAndArchiveMonitoring(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	// Remove an empty future partition. A maintenance run must restore it
	// without touching an eligible row, even when the S3 job is suspended.
	var part string
	if err := s.db.QueryRow(`SELECT 'telemetry_records_'||to_char((now() AT TIME ZONE 'UTC')+interval '2 months','YYYYMM')`).Scan(&part); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("DROP TABLE " + part + `; INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 VALUES ('t','d','old',1,'telemetry','1',now()-interval '180 days',true)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.PrepareTelemetryPartitions(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec("SELECT 1 FROM " + part); err != nil {
		t.Fatal(err)
	}
	if err := archiveRun(t, s.db).Finish(ctx, true); err != nil {
		t.Fatal(err)
	}
	paused, err := telemetrypg.Storage(ctx, s.db, 0)
	if err != nil || paused.OverflowRows != 1 || paused.OverdueSeconds != 0 || paused.ArchiveFailed != 0 {
		t.Fatal(paused, err)
	}
	active, err := telemetrypg.Storage(ctx, s.db, 30)
	if err != nil || active.ArchiveFailed != 1 || active.OverdueSeconds < 149*86400 {
		t.Fatal(active, err)
	}
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if err := archiveRun(t, s.db).Finish(ctx, false); err != nil {
		t.Fatal(err)
	}
	clean, err := telemetrypg.Storage(ctx, s.db, 30)
	if err != nil || clean.OverflowRows != 0 || clean.ArchiveFailed != 0 || clean.OverdueSeconds != 0 || clean.ArchiveBytes == 0 {
		t.Fatal(clean, err)
	}
}

func TestRejectionRetentionKeepsDecisionAfterPayloadRemoval(t *testing.T) {
	ctx, s := t.Context(), isolatedPostgresStore(t)
	if _, err := s.db.Exec(`INSERT INTO telemetry_rejections(tenant_id,device_id,msg_id,ts,received_at,payload,reason)
        SELECT 't','d',id,1,statement_timestamp()-make_interval(days=>age),'{"soc":101}','range'
        FROM (VALUES ('recent',5),('dedup',40),('expired',91)) v(id,age)`); err != nil {
		t.Fatal(err)
	}
	if err := telemetrypg.ExpireHistory(ctx, s.db, 30, 30, 1); err == nil {
		t.Fatal("invalid retention allowed")
	}
	for range 2 {
		if err := telemetrypg.ExpireHistory(ctx, s.db, 30, 90, 1); err != nil {
			t.Fatal(err)
		}
	}
	var valid bool
	if err := s.db.QueryRow(`SELECT count(*)=2 AND bool_and((msg_id='recent')=(payload IS NOT NULL))
        FROM telemetry_rejections`).Scan(&valid); err != nil || !valid {
		t.Fatal(valid, err)
	}
	result, err := s.TelemetryReceipts(ctx, "t", "d", []string{"recent", "dedup", "expired"})
	if err != nil || len(result.Rejected) != 2 || result.Rejected["dedup"] != "range" || result.Rejected["recent"] != "range" {
		t.Fatal(result, err)
	}
	env := contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: "dedup", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{"soc":60}`)}
	if _, err = s.RecordTelemetryContext(ctx, env); !errors.Is(err, telemetry.ErrRejected) {
		t.Fatalf("duplicate lost its rejection: %v", err)
	}
	env.MsgID = "expired"
	if _, err = s.RecordTelemetryContext(ctx, env); err != nil {
		t.Fatal(err)
	}
	snapshot, err := telemetrypg.Storage(ctx, s.db, 30)
	if err != nil || snapshot.RejectionBytes <= 0 {
		t.Fatal(snapshot, err)
	}
}

type archiveHook func(context.Context, io.ReadSeeker) error

func (f archiveHook) Archive(ctx context.Context, _ string, file io.ReadSeeker, _ string, _ int64) error {
	return f(ctx, file)
}

func archiveRun(t *testing.T, db *sql.DB) *telemetrypg.ArchiveRun {
	t.Helper()
	job, err := telemetrypg.BeginArchive(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func refreshFlow(t *testing.T, ctx context.Context, db *sql.DB, days int) error {
	job := archiveRun(t, db)
	defer job.Release(ctx)
	return job.RefreshArchiveFlow(ctx, days)
}

func TestArchiveLeaseFencesLateWriters(t *testing.T) {
	t.Run("job status", func(t *testing.T) {
		s := isolatedPostgresStore(t)
		ctx := t.Context()
		old := archiveRun(t, s.db)
		if _, err := telemetrypg.BeginArchive(ctx, s.db); !errors.Is(err, telemetrypg.ErrArchiveBusy) {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, "UPDATE telemetry_archive_status SET lease_until=now()-interval '1 second'"); err != nil {
			t.Fatal(err)
		}
		next := archiveRun(t, s.db)
		old.Release(ctx)
		if err := next.Finish(ctx, false); err != nil {
			t.Fatal(err)
		}
		if err := old.Finish(ctx, true); !errors.Is(err, telemetrypg.ErrLeaseLost) {
			t.Fatal(err)
		}
		if err := next.Finish(ctx, true); !errors.Is(err, telemetrypg.ErrLeaseLost) {
			t.Fatal(err)
		}
		st, err := telemetrypg.Storage(ctx, s.db, 30)
		if err != nil || st.ArchiveFailed != 0 || st.LastSuccess == 0 {
			t.Fatal(st, err)
		}
	})

	s := isolatedPostgresStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s.db.SetMaxOpenConns(1)
	var start time.Time
	if err := s.db.QueryRowContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,measurements,tdengine_written)
 VALUES ('t','d','old',1,'telemetry','1',now()-interval '40 days','{"soc":12}',true) RETURNING received_at`).Scan(&start); err != nil {
		t.Fatal(err)
	}
	var manual bytes.Buffer
	if _, err := telemetrypg.ExportWindow(ctx, s.db, "t", start, start.Add(time.Minute), &manual); err != nil {
		t.Fatal(err)
	}
	// With one connection, a DB transaction surviving into object storage
	// would deadlock both normal writes and a competing job.
	interrupted := archiveHook(func(ctx context.Context, f io.ReadSeeker) error {
		if _, err := f.Seek(0, 0); err != nil {
			return err
		}
		gz, err := gzip.NewReader(f)
		if err != nil {
			return err
		}
		defer gz.Close()
		data, err := io.ReadAll(gz)
		if err != nil || !bytes.Equal(data, manual.Bytes()) || !bytes.Contains(data, []byte("measurements")) {
			t.Fatal("different export formats", err)
		}
		if _, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); err == nil || !strings.Contains(err.Error(), "leased") {
			t.Fatalf("competing lease: %v", err)
		}
		_, err = s.db.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 SELECT 't','d','late',2,'telemetry','1',received_at,true FROM telemetry_records WHERE msg_id='old';
 UPDATE telemetry_archive_status SET lease_until=now()-interval '1 second'`)
		if err != nil {
			return err
		}
		if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); err != nil || n != 2 {
			t.Fatal("takeover", n, err)
		}
		return nil
	})
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, interrupted, 30); err == nil || !strings.Contains(err.Error(), "lease lost") || n != 0 {
		t.Fatal(n, err)
	}
	snapshot, err := telemetrypg.Storage(ctx, s.db, 30)
	if err != nil || snapshot.ArchiveObjects != 1 || snapshot.ArchiveSamples != 2 || snapshot.BatchSeconds <= 0 {
		t.Fatal(snapshot, err)
	}
}

func TestArchiveFlowAndMinuteBudget(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.db.Exec(`INSERT INTO telemetry_minutes(tenant_id,minute_at,shard,samples)
 SELECT 't',now()-interval '100 days'-n*interval '1 minute',0,1 FROM generate_series(1,10001) n;
 INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 VALUES ('t','d','archive',1,'telemetry','1',now()-interval '30 days 1 hour',true)`); err != nil {
		t.Fatal(err)
	}
	if err := telemetrypg.ExpireHistory(ctx, s.db, 30, 90, 1); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := s.db.QueryRow("SELECT count(*) FROM telemetry_minutes WHERE minute_at<now()-interval '90 days'").Scan(&left); err != nil || left != 1 {
		t.Fatal(left, err)
	}
	changed := archiveHook(func(ctx context.Context, _ io.ReadSeeker) error {
		_, err := s.db.ExecContext(ctx, "UPDATE telemetry_records SET payload='{\"corrected\":true}' WHERE msg_id='archive'")
		return err
	})
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, changed, 30); err == nil || !strings.Contains(err.Error(), "mismatch") || n != 0 {
		t.Fatal(n, err)
	}
	if err := refreshFlow(t, ctx, s.db, 30); err != nil {
		t.Fatal(err)
	}
	snapshot, err := telemetrypg.Storage(ctx, s.db, 30)
	if err != nil || snapshot.NetDueDay != 1 || snapshot.ArchiveObjects != 0 {
		t.Fatal(snapshot, err)
	}
	allowRetry(t, s)
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestArchiveWhileTelemetryArrives(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 SELECT 't','d','old-'||i,1,'telemetry','1',now()-interval '40 days',true FROM generate_series(1,10001) i`); err != nil {
		t.Fatal(err)
	}
	uploading, release := make(chan struct{}), make(chan struct{})
	sink := archiveHook(func(ctx context.Context, _ io.ReadSeeker) error {
		close(uploading)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	done := make(chan error, 1)
	var count int
	go func() {
		var err error
		count, err = telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
		done <- err
	}()
	select {
	case <-uploading:
	case err := <-done:
		t.Fatalf("ended before upload: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, writeErr := s.db.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 SELECT 't','d','live-'||i,1,'telemetry','1',now(),true FROM generate_series(1,1000) i`)
	close(release)
	if err := <-done; err != nil || count != 10000 || writeErr != nil {
		t.Fatal(count, err, writeErr)
	}
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	var live, archived int
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM telemetry_records WHERE msg_id LIKE 'live-%'), samples FROM telemetry_archive_status`).Scan(&live, &archived); err != nil || live != 1000 || archived != 10001 {
		t.Fatal(live, archived, err)
	}
}

func allowRetry(t *testing.T, s *testStore) {
	t.Helper()
	if _, err := s.db.ExecContext(t.Context(), `UPDATE telemetry_archive_failures SET retry_at=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
}

type tenantSink struct{ verifiedSink }

func (s tenantSink) Archive(ctx context.Context, key string, f io.ReadSeeker, sum string, size int64) error {
	if strings.HasPrefix(key, "broken/") {
		return fmt.Errorf("%w: tenant object rejected", archive.ErrTenantData)
	}
	return s.verifiedSink.Archive(ctx, key, f, sum, size)
}

func TestArchiveIsolatesTenantFailures(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	insert := func(tenant, id string, age int) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 VALUES ($1,'d',$2,1,'telemetry','1',now()-make_interval(days=>$3),true)`, tenant, id, age); err != nil {
			t.Fatal(err)
		}
	}
	run := func(sink archive.Sink) error {
		job := archiveRun(t, s.db)
		err := job.Ship(ctx, sink, 30, 90, application.Limits{Batches: 4}, t.Logf)
		if statusErr := job.Finish(ctx, err != nil); statusErr != nil {
			t.Fatal(statusErr)
		}
		return err
	}
	status := func() telemetrypg.StorageSnapshot {
		t.Helper()
		view, err := telemetrypg.Storage(ctx, s.db, 30)
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	if view := status(); view.LastSuccess != 0 || view.LastFinished != 0 {
		t.Fatal(view)
	}
	if err := run(verifiedSink{}); err != nil {
		t.Fatal(err)
	}
	empty := status()
	if empty.LastSuccess == 0 || empty.LastSuccess != empty.LastFinished || empty.VerifiedAt != 0 {
		t.Fatal(empty)
	}
	insert("broken", "first", 50)
	if err := run(failingSink{}); err == nil || status().FailedTenants != 0 {
		t.Fatalf("storage failure isolated as tenant failure: %v", err)
	}
	for i, id := range []string{"second", "third"} {
		insert("healthy", id, 40)
		if i > 0 {
			allowRetry(t, s)
		}
		var deferred *archive.Deferred
		if err := run(tenantSink{}); !errors.As(err, &deferred) || deferred.Tenant != "broken" || deferred.Attempts != i+1 {
			t.Fatal(err)
		}
		view := status()
		if view.FailedTenants != 1 || view.BatchBytes <= 0 || view.BatchSamples != 1 || view.SampleTime <= 0 || view.ArchiveFailed != 1 || view.LastSuccess != empty.LastSuccess || view.LastFinished <= empty.LastFinished || view.ArchiveSamples != float64(i+1) {
			t.Fatal(view)
		}
		var retained bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_records WHERE tenant_id='broken')
 AND NOT EXISTS(SELECT 1 FROM telemetry_records WHERE tenant_id='healthy')
 AND EXISTS(SELECT 1 FROM telemetry_archive_failures WHERE retry_at>now())`).Scan(&retained); err != nil || !retained {
			t.Fatal(retained, err)
		}
		if err := run(verifiedSink{}); err == nil {
			t.Fatal("cooldown reported as success")
		}
	}
	allowRetry(t, s)
	if err := run(verifiedSink{}); err != nil {
		t.Fatal(err)
	}
	if v := status(); v.FailedTenants != 0 || v.ArchiveFailed != 0 || v.LastSuccess != v.LastFinished || v.ArchiveSamples != 3 {
		t.Fatal(v)
	}
}

func TestArchiveRetentionAcrossDST(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	s.db.SetMaxOpenConns(1)
	if _, err := s.db.ExecContext(ctx, "SET TIME ZONE 'America/Los_Angeles'"); err != nil {
		t.Fatal(err)
	}
	// Select a retention window whose endpoints have different UTC offsets.
	// Place a receipt halfway between a civil-day and a 24-hour cutoff.
	var days int
	var stamp time.Time
	var due bool
	if err := s.db.QueryRowContext(ctx, `WITH windows AS (
 SELECT d,now()-make_interval(days=>d) AS civil,now()-make_interval(hours=>24*d) AS fixed
 FROM generate_series(7,366)d)
 SELECT d,civil+(fixed-civil)/2,civil<fixed FROM windows
 WHERE abs(extract(epoch FROM fixed-civil))=3600 LIMIT 1`).Scan(&days, &stamp, &due); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 VALUES ('t','d','dst',1,'telemetry','1',$1,true)`, stamp); err != nil {
		t.Fatal(err)
	}
	if err := archiveRun(t, s.db).Finish(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := refreshFlow(t, ctx, s.db, days); err != nil {
		t.Fatal(err)
	}
	v, err := telemetrypg.Storage(ctx, s.db, days)
	if err != nil || (v.OverdueSeconds > 0) != due || (v.NetDueDay == 1) != due {
		t.Fatal(days, due, v, err)
	}
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, days); err != nil || (n == 1) != due {
		t.Fatal(n, due, err)
	}
}

const archivePageRows = 4100

func seedArchivePages(t *testing.T, s *testStore) {
	t.Helper()
	ctx := t.Context()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records
 (tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written,payload)
 SELECT 't','d','page-'||i,1,'telemetry','1',statement_timestamp()-interval '40 days',true,
 jsonb_build_object('data',repeat('x',8192)) FROM generate_series(1,$1::int) i ORDER BY i`, archivePageRows); err != nil {
		t.Fatal(err)
	}
}

// A single timestamp can span two byte-limited pages. Account for the
// serialized envelope too and resume at the first row that did not fit.
func TestArchiveByteBudgetAcrossEqualTimestamps(t *testing.T) {
	ctx := t.Context()
	s := isolatedPostgresStore(t)
	const rows = archivePageRows
	seedArchivePages(t, s)
	job := archiveRun(t, s.db)
	defer job.Release(ctx)
	ship := job.Batches(verifiedSink{}, 30, application.Limits{Batches: 2})
	first, err := ship(ctx)
	n := first.Samples
	if err != nil || n <= 0 || n >= rows {
		t.Fatalf("first page=%d err=%v", n, err)
	}
	var size, left int
	var next string
	if err := s.db.QueryRowContext(ctx, `SELECT last_batch_bytes,
 (SELECT count(*) FROM telemetry_records),
 (SELECT msg_id FROM telemetry_records ORDER BY received_at,id LIMIT 1)
 FROM telemetry_archive_status`).Scan(&size, &left, &next); err != nil {
		t.Fatal(err)
	}
	if first.RawBytes != size {
		t.Fatalf("pacing uses %d bytes, status recorded %d", first.RawBytes, size)
	}
	if size > 32<<20 || size < (32<<20)-9000 || left != rows-n || next != fmt.Sprintf("page-%d", n+1) {
		t.Fatalf("bytes=%d removed=%d left=%d next=%s", size, n, left, next)
	}
	if second, err := ship(ctx); err != nil || !second.Prefetched || second.Samples != left || second.RawBytes <= 0 || second.RawBytes >= size {
		t.Fatalf("second page=%+v want=%d err=%v", second, left, err)
	}
}

// A matching page head cannot replace the transaction's row-version checks.
func TestArchivePrefetchGuards(t *testing.T) {
	for _, scenario := range []string{"older receipt", "changed row", "upload failed", "paced"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			s := isolatedPostgresStore(t)
			seedArchivePages(t, s)
			job := archiveRun(t, s.db)
			defer job.Release(ctx)
			limits := application.Limits{Batches: 3}
			if scenario == "paced" {
				limits.MiBPerSecond = 1
			}
			calls := 0
			sink := archiveHook(func(context.Context, io.ReadSeeker) error {
				calls++
				if calls == 1 && scenario == "upload failed" {
					return errors.New("failed upload")
				}
				return nil
			})
			ship := job.Batches(sink, 30, limits)
			first, err := ship(ctx)
			if scenario == "upload failed" {
				if err == nil || first.Samples != 0 {
					t.Fatal(first, err)
				}
				first, err = ship(ctx)
			}
			if err != nil || first.Samples == 0 || first.Prefetched {
				t.Fatal(first, err)
			}
			left := archivePageRows - first.Samples
			switch scenario {
			case "older receipt":
				if _, err = s.db.ExecContext(ctx, `INSERT INTO telemetry_records
 (tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 VALUES ('t','d','older',1,'telemetry','1',statement_timestamp()-interval '45 days',true)`); err != nil {
					t.Fatal(err)
				}
				older, err := ship(ctx)
				if err != nil || older.Prefetched || older.Samples != 1 {
					t.Fatal(older, err)
				}
			case "changed row":
				if _, err = s.db.ExecContext(ctx, `UPDATE telemetry_records SET payload='{"fresh":true}' WHERE msg_id=$1`, fmt.Sprintf("page-%d", archivePageRows)); err != nil {
					t.Fatal(err)
				}
				stale, err := ship(ctx)
				if err == nil || !strings.Contains(err.Error(), "snapshot") || stale.Samples != 0 {
					t.Fatal(stale, err)
				}
				var remaining, marked int
				if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM telemetry_records), (SELECT count(*) FROM telemetry_receipts WHERE archived_at IS NOT NULL)`).Scan(&remaining, &marked); err != nil || remaining != left || marked != first.Samples {
					t.Fatal(remaining, marked, err)
				}
			}
			last, err := ship(ctx)
			if err != nil || last.Samples != left || last.Prefetched != (scenario == "upload failed") {
				t.Fatal(last, left, err)
			}
		})
	}
}

// Rows can arrive in reverse receipt order. Only pages with one timestamp
// have monotonically increasing IDs.
func TestArchiveOutOfOrderIDs(t *testing.T) {
	ctx := t.Context()
	s := isolatedPostgresStore(t)
	if _, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records
 (tenant_id,device_id,msg_id,ts,type,version,received_at,tdengine_written)
 SELECT 't','d','reverse-'||i,1,'telemetry','1',
 date_trunc('day',statement_timestamp(),'UTC') - interval '40 days' + i*interval '1 second',i<>2
 FROM generate_series(3,1,-1) i ORDER BY i DESC`); err != nil {
		t.Fatal(err)
	}
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); err != nil || n != 2 {
		t.Fatalf("archived=%d err=%v", n, err)
	}
	var retained string
	var marked int
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT msg_id FROM telemetry_records),
 (SELECT count(*) FROM telemetry_receipts WHERE archived_at IS NOT NULL)`).Scan(&retained, &marked); err != nil || retained != "reverse-2" || marked != 2 {
		t.Fatalf("retained=%q marked=%d err=%v", retained, marked, err)
	}
}
