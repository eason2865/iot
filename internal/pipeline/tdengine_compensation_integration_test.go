package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/instrument"
	"iot/internal/pgstore"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
	telemetrypg "iot/internal/telemetry/postgres"
	"iot/internal/telemetry/tdengine"
)

func shortRetentionWriter(t *testing.T) *tdengine.Writer {
	t.Helper()
	w, _, _ := shortRetentionFixture(t, nil)
	return w
}

func shortRetentionFixture(t *testing.T, metrics *instrument.Metrics) (*tdengine.Writer, *sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("IOT_TDENGINE_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_TDENGINE_TEST_DSN")
	}
	database := fmt.Sprintf("range_%d", time.Now().UnixNano())
	admin, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec("DROP DATABASE IF EXISTS " + database); _ = admin.Close() })
	// Pin retention rather than depending on the integration server's defaults.
	if _, err := admin.Exec("CREATE DATABASE " + database + " PRECISION 'ms' DURATION 1 KEEP 3"); err != nil {
		t.Fatal(err)
	}
	w, err := tdengine.New(tdengine.Config{DSN: dsn, Database: database}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w, admin, database
}

func TestHistoryPrecisionAcrossProjection(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	model := productmodel.Model{ID: "meter", Label: "Meter", Version: 1,
		Metrics: []productmodel.Metric{{Key: "reading", Label: "Reading", Min: -1e16, Max: 1e16}}}
	if err := s.PublishProductModel(ctx, "t", model); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "meter", ProductID: model.ID, Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	end := start.Add(time.Minute)
	var records []telemetry.Record
	for i, raw := range []string{`{"reading":9007199254740993}`, `{"reading":-9007199254740992}`} {
		rec, err := s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "meter", MsgID: fmt.Sprint(i),
			Ts: start.UnixMilli() + int64(i), Type: "telemetry", Version: "v1", Payload: []byte(raw)})
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, rec)
	}
	// Exact JSONB inputs sum to one, but the two float64 measurements cancel.
	var sum int
	if err := s.db.QueryRowContext(ctx, "SELECT sum((payload->>'reading')::numeric) FROM telemetry_records").Scan(&sum); err != nil || sum != 1 {
		t.Fatalf("raw payload sum=%d err=%v", sum, err)
	}
	check := func(source string, points []telemetry.Point, err error) {
		t.Helper()
		if err != nil || len(points) != 1 || points[0].Count != 2 || points[0].Value != 0 {
			t.Fatalf("%s history=%+v err=%v", source, points, err)
		}
	}
	points, _, err := s.FleetHistory(ctx, "t", "meter", "reading", start, end, false)
	check("PostgreSQL", points, err)

	w := shortRetentionWriter(t)
	if err := w.WriteBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkTelemetryTDengineWrittenContext(ctx, records...); err != nil {
		t.Fatal(err)
	}
	// Read the projection directly too, so fallback cannot mask a sink failure.
	points, err = w.Series(ctx, "t", "meter", "reading", start, end, time.Time{}, telemetry.HistoryWidth(start, end))
	check("TDengine", points, err)
	s.AttachHistory(w)
	points, _, err = s.FleetHistory(ctx, "t", "meter", "reading", start, end, false)
	check("after projection", points, err)
}

func TestTimestampRangeRejectionDoesNotBlockCompensation(t *testing.T) {
	s := isolatedPostgresStore(t)
	w := shortRetentionWriter(t)
	for i, msg := range []string{"out-of-retention", "healthy"} {
		ts := time.Now().UnixMilli()
		if i == 0 {
			ts = 946684800000
		}
		env := contracts.Envelope{MsgID: msg, TenantID: "t", DeviceID: "d", Ts: ts, Type: "temp", Version: "v1", Payload: []byte(`{}`)}
		if err := contracts.ValidateEnvelope(env); err != nil {
			t.Fatal(err)
		}
		if _, err := s.RecordTelemetryContext(t.Context(), env); err != nil {
			t.Fatal(err)
		}
	}
	rows, next, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("scan: %v %v", rows, err)
	}
	if err = w.WriteTelemetry(rows[0]); err == nil || !strings.Contains(err.Error(), "0x60b") {
		t.Fatalf("expected real retention error, got %v", err)
	}
	worker := &Worker{store: s, tdengine: w}
	if !worker.compensateTelemetryRows(t.Context(), rows, s) {
		t.Fatal("permanent timestamp rejection prevented cursor advance")
	}
	rows, _, err = s.ClaimUnwrittenTelemetry(t.Context(), 0, next, nil, 1)
	if err != nil || len(rows) != 1 || rows[0].MsgID != "healthy" {
		t.Fatalf("later batch: %v %v", rows, err)
	}
	if !worker.compensateTelemetryRows(t.Context(), rows, s) {
		t.Fatal("healthy later batch failed")
	}
	healthyReceipt := rows[0]
	rows, _, err = s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 2)
	if err != nil || len(rows) != 0 {
		t.Fatalf("quarantine re-claimed: %v %v", rows, err)
	}
	meter := instrument.NewMetrics()
	s.AttachMetrics(meter)
	if err := pgstore.NewBacklogMetrics(meter).Sample(t.Context(), s.PostgresStore); err != nil {
		t.Fatal(err)
	}
	if body := scrapeMetrics(t, meter); !strings.Contains(body, `iot_backlog_records{queue="tdengine_rejected"} 1`) {
		t.Fatal("compensation quarantine was invisible to alerts")
	}
	state, err := telemetrypg.MarkRejected(t.Context(), s.db, healthyReceipt, "invalid_field")
	if err != nil || !state.TDengineWritten || state.Rejection != "" {
		t.Fatal("stale rejection won over completed receipt", state, err)
	}
	res, err := s.db.Exec(`UPDATE telemetry_records SET tdengine_rejection=NULL,tdengine_dlq_sent=false WHERE msg_id='out-of-retention' AND tdengine_rejection='timestamp_range' AND compensation_until IS NULL`)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatal("missing quarantine reason")
	}
	rows, _, err = s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 2)
	if err != nil || len(rows) != 1 || rows[0].MsgID != "out-of-retention" {
		t.Fatalf("repair failed: %v %v", rows, err)
	}
	var poison, healthy bool
	if err = s.db.QueryRow(`SELECT BOOL_OR(tdengine_written) FILTER(WHERE msg_id='out-of-retention'), BOOL_OR(tdengine_written) FILTER(WHERE msg_id='healthy') FROM telemetry_records`).Scan(&poison, &healthy); err != nil || poison || !healthy {
		t.Fatalf("completion poison=%v healthy=%v err=%v", poison, healthy, err)
	}
}

func TestTDengineRejectsUnsupportedDatabasePrecision(t *testing.T) {
	dsn := os.Getenv("IOT_TDENGINE_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_TDENGINE_TEST_DSN")
	}
	db, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, precision := range []string{"us", "ns"} {
		t.Run(precision, func(t *testing.T) {
			name := fmt.Sprintf("precision_%d", time.Now().UnixNano())
			if _, err := db.Exec("CREATE DATABASE " + name + " PRECISION '" + precision + "'"); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = db.Exec("DROP DATABASE IF EXISTS " + name) })
			w, err := tdengine.New(tdengine.Config{DSN: dsn, Database: name}, nil)
			if w != nil {
				_ = w.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "unsupported precision \""+precision+"\": require ms") {
				t.Fatalf("unsupported %s precision accepted: %v", precision, err)
			}
		})
	}
}

func TestHistoricalOversizedRowDoesNotBlockRealTDengine(t *testing.T) {
	dsn := os.Getenv("IOT_TDENGINE_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_TDENGINE_TEST_DSN to run TDengine regressions")
	}
	s := isolatedPostgresStore(t)
	database := fmt.Sprintf("regression_%d", time.Now().UnixNano())
	inspect, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inspect.Close() })
	td, err := tdengine.New(tdengine.Config{DSN: dsn, Database: database}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := inspect.Exec("DROP DATABASE IF EXISTS " + database)
		if err != nil {
			t.Error(err)
		}
		_ = td.Close()
	})
	for _, msg := range []string{"historical", "healthy"} {
		_, err = s.RecordTelemetryContext(t.Context(), contracts.Envelope{MsgID: msg, TenantID: "t", DeviceID: "d", Ts: time.Now().UnixMilli(), Type: "temp", Version: "v1", Payload: []byte(`{"v":1}`)})
		if err != nil {
			t.Fatal(err)
		}
	}
	poison := strings.Repeat("x", 65)
	if _, err = s.db.Exec(`UPDATE telemetry_records SET msg_id=$1 WHERE msg_id='historical'`, poison); err != nil {
		t.Fatal(err)
	}
	rows, next, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 500)
	if err != nil || len(rows) != 2 || next == 0 {
		t.Fatalf("scan=%+v next=%d err=%v", rows, next, err)
	}
	worker := &Worker{store: s, tdengine: td}
	if !worker.compensateTelemetryRows(t.Context(), rows, s) {
		t.Fatal("permanent row prevented cursor advance")
	}
	var healthyWritten, poisonWritten bool
	if err = s.db.QueryRow(`SELECT BOOL_OR(tdengine_written) FILTER(WHERE msg_id='healthy'),BOOL_OR(tdengine_written) FILTER(WHERE msg_id=$1) FROM telemetry_records`, poison).Scan(&healthyWritten, &poisonWritten); err != nil {
		t.Fatal(err)
	}
	if !healthyWritten || poisonWritten {
		t.Fatalf("completion: healthy=%v poison=%v", healthyWritten, poisonWritten)
	}
	var count int64
	if err = inspect.QueryRow("SELECT COUNT(*) FROM " + database + ".telemetry").Scan(&count); err != nil || count != 1 {
		t.Fatalf("TDengine count=%d err=%v", count, err)
	}
}

func TestSameMillisecondTelemetryAndReplay(t *testing.T) {
	dsn := os.Getenv("IOT_TDENGINE_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_TDENGINE_TEST_DSN")
	}
	s := isolatedPostgresStore(t)
	database := fmt.Sprintf("collision_%d", time.Now().UnixNano())
	inspect, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inspect.Close() })
	td, err := tdengine.New(tdengine.Config{DSN: dsn, Database: database}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = inspect.Exec("DROP DATABASE " + database); _ = td.Close() })
	ts := time.Now().UnixMilli()
	for _, id := range []string{"msg-a", "msg-b"} {
		_, err := s.RecordTelemetryContext(t.Context(), contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: id, Ts: ts, Type: "telemetry", Version: "v1", Payload: []byte(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
	}
	records, _, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 10)
	if err != nil || len(records) != 2 {
		t.Fatalf("inbox: %v %v", records, err)
	}
	worker := Worker{store: s, tdengine: td}
	for _, batch := range [][]telemetry.Record{records, records[:1]} {
		if !worker.compensateTelemetryRows(t.Context(), batch, s) {
			t.Fatal("worker failed to write batch")
		}
		var completed int
		if err := s.db.QueryRow("SELECT count(*) FROM telemetry_records WHERE tdengine_written").Scan(&completed); err != nil || completed != 2 {
			t.Fatalf("completed=%d err=%v", completed, err)
		}
		var total int
		if err := inspect.QueryRow("SELECT count(*) FROM " + database + ".telemetry").Scan(&total); err != nil || total != 2 {
			t.Fatalf("stored=%d err=%v", total, err)
		}
		for _, id := range []string{"msg-a", "msg-b"} {
			var at time.Time
			if err := inspect.QueryRow("SELECT ts FROM " + database + ".telemetry WHERE msg_id='" + id + "'").Scan(&at); err != nil || at.UnixMilli() != ts {
				t.Fatalf("%s at=%s err=%v", id, at, err)
			}
		}
	}
}

func TestTDengineRefusesTableMissingMessageKey(t *testing.T) {
	dsn := os.Getenv("IOT_TDENGINE_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_TDENGINE_TEST_DSN")
	}
	db, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	database := fmt.Sprintf("invalid_key_%d", time.Now().UnixNano())
	if _, err = db.Exec("CREATE DATABASE " + database); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP DATABASE " + database)
	for _, table := range []string{"telemetry", "telemetry_points"} {
		name := database + "." + table
		if _, err = db.Exec("CREATE STABLE " + name + " (ts timestamp,msg_id varchar(64)) TAGS(device_id varchar(64))"); err != nil {
			t.Fatal(err)
		}
		w, err := tdengine.New(tdengine.Config{DSN: dsn, Database: database}, nil)
		if w != nil {
			w.Close()
		}
		if err == nil || !strings.Contains(err.Error(), name+" requires msg_id COMPOSITE KEY") {
			t.Fatalf("unexpected schema result for %s: %v", name, err)
		}
		if _, err = db.Exec("DROP STABLE " + name); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCompensationWorkersLeaseDisjointBoundedPages(t *testing.T) {
	s := isolatedPostgresStore(t)
	_, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT 't','d',i::text,1,'test','v1',jsonb_build_object('raw',repeat('x',950000)),now()-interval '3 minutes' FROM generate_series(1,20)i`)
	if err != nil {
		t.Fatal(err)
	}
	claim := func() []telemetry.Record {
		rows, _, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, []string{"t"}, 500)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	a, b := claim(), claim()
	if len(a) != 8 || len(b) != 8 {
		t.Fatalf("claims %d %d", len(a), len(b))
	}
	ids := map[string]bool{}
	for _, row := range append(a, b...) {
		if ids[row.MsgID] {
			t.Fatalf("concurrent lease: %s", row.MsgID)
		}
		ids[row.MsgID] = true
	}
	if _, err := s.db.Exec(`UPDATE telemetry_records SET compensation_until=now() WHERE msg_id=$1`, a[0].MsgID); err != nil {
		t.Fatal(err)
	}
	next := claim()
	if len(next) != 5 || next[0].MsgID != a[0].MsgID {
		t.Fatalf("takeover: %+v", next)
	}
}

func TestReleaseSkipsReassignedLease(t *testing.T) {
	s := isolatedPostgresStore(t)
	_, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT 't','d',i::text,1,'test','v1','{}',now()-interval '3 minutes' FROM generate_series(1,3)i`)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(n int) []telemetry.Record {
		rows, _, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 3)
		if err != nil || len(rows) != n {
			t.Fatalf("got %d rows, want %d: %v", len(rows), n, err)
		}
		return rows
	}
	first := claim(3)
	if _, err = s.db.Exec(`UPDATE telemetry_records SET compensation_until=now() WHERE id=$1`, first[1].ReceiptID); err != nil {
		t.Fatal(err)
	}
	claim(1)
	if err = s.ReleaseUnattemptedTelemetry(t.Context(), first[1:]); err != nil {
		t.Fatal(err)
	}
	if next := claim(1); next[0].ReceiptID != first[2].ReceiptID {
		t.Fatal("released another lease")
	}
}

func TestSmallPayloadsUseFullCompensationPage(t *testing.T) {
	s := isolatedPostgresStore(t)
	if _, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at)
 SELECT 't','d',i::text,1,'test','v1',now()-interval '3 minutes' FROM generate_series(1,600)i`); err != nil {
		t.Fatal(err)
	}
	var cursor int64
	for _, want := range []int{128, 128, 128, 128, 88, 0} {
		rows, next, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, cursor, nil, 500)
		if err != nil || len(rows) != want {
			t.Fatalf("got=%d want=%d err=%v", len(rows), want, err)
		}
		cursor = next
	}
}

func TestCompensationReclaimsEarlyLeaseDuringContinuousBacklog(t *testing.T) {
	s := isolatedPostgresStore(t)
	if _, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,compensation_until)
 SELECT 't','d',i::text,1700000000000,'test','v1',now()-interval '3 minutes',CASE WHEN i=1 THEN now()+interval '1 minute' END FROM generate_series(1,1600)i`); err != nil {
		t.Fatal(err)
	}
	var cursor telemetry.ScanCursor
	now := time.Now()
	for page := 0; page < 10; page++ {
		after, probe := cursor.Start(now)
		rows, next, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, after, nil, telemetry.MaxClaimSize)
		if err != nil || len(rows) == 0 {
			t.Fatalf("page %d: %d rows %v", page, len(rows), err)
		}
		if page == 0 {
			if rows[0].MsgID != "2" {
				t.Fatal("live lease was stolen")
			}
			if _, err := s.db.Exec(`UPDATE telemetry_records SET compensation_until=now()-interval '1 second' WHERE msg_id='1'`); err != nil {
				t.Fatal(err)
			}
		}
		if probe && rows[0].MsgID == "1" {
			return
		}
		cursor.Finish(now, probe, next, false)
	}
	t.Fatal("expired lease stayed behind cursor")
}

// A sink success followed by a failed PostgreSQL marker must commit Kafka
// without dead-lettering. Compensation then repairs the same TDengine row.
func TestLiveWriteMarkerFailureRecoversWithoutDeadLetter(t *testing.T) {
	dsn := os.Getenv("IOT_TDENGINE_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_TDENGINE_TEST_DSN")
	}
	s := isolatedPostgresStore(t)
	brokers, topic := regressionKafkaTopic(t)
	database := fmt.Sprintf("marker_%d", time.Now().UnixNano())
	inspect, err := sql.Open("taosRestful", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inspect.Close() })
	td, err := tdengine.New(tdengine.Config{DSN: dsn, Database: database}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = inspect.Exec("DROP DATABASE " + database); _ = td.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	rec, err := s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: "m", Type: "temp", Version: "v1", Ts: time.Now().UnixMilli(), Payload: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("ALTER TABLE telemetry_records ADD CONSTRAINT fail_marker CHECK (NOT tdengine_written)"); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, BatchSize: 1, RequiredAcks: kafka.RequireAll}
	defer writer.Close()
	if err = writer.WriteMessages(ctx, kafka.Message{Value: raw}); err != nil {
		t.Fatal(err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20})
	defer reader.Close()
	msg, err := reader.FetchMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// No DLQ writer: any accidental dead-letter attempt returns an error.
	worker := Worker{metrics: instrument.NewMetrics(), store: s, compensation: s, tdengine: td, telemetryReader: reader}
	if err = worker.handleTelemetry(ctx, []kafka.Message{msg}); err != nil {
		t.Fatal(err)
	}
	if got := scrapeMetrics(t, worker.metrics); !strings.Contains(got, `iot_device_worker_total{kind="telemetry",result="mark_error"} 1`+"\n") || strings.Contains(got, `iot_device_worker_total{kind="telemetry",result="ok"} 1`+"\n") {
		t.Error("an unconfirmed receipt must count as mark_error, not ok")
	}
	assertOneRow := func() {
		t.Helper()
		var total int
		if err := inspect.QueryRowContext(ctx, "SELECT count(*) FROM "+database+".telemetry").Scan(&total); err != nil || total != 1 {
			t.Fatalf("TDengine rows=%d err=%v", total, err)
		}
	}
	assertOneRow()
	if _, err = s.db.Exec("ALTER TABLE telemetry_records DROP CONSTRAINT fail_marker"); err != nil {
		t.Fatal(err)
	}
	pending, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, nil, 1)
	if err != nil || len(pending) != 1 {
		t.Fatal(pending, err)
	}
	if !worker.compensateTelemetryRows(ctx, pending, s) {
		t.Fatal("repair failed")
	}
	stored, err := telemetrypg.ReadReceipt(ctx, s.db, rec)
	if err != nil || !stored.TDengineWritten {
		t.Fatal(stored, err)
	}
	assertOneRow()
}

func TestQuarantinedReceiptRetriesOnlyMissingDeadLetter(t *testing.T) {
	s := isolatedPostgresStore(t)
	brokers, topic := regressionKafkaTopic(t)
	_, dlq := regressionKafkaTopic(t)
	td := shortRetentionWriter(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	rec, err := s.RecordTelemetryContext(ctx, contracts.Envelope{MsgID: "early", TenantID: "t", DeviceID: "d", Ts: 946684800000, Type: "telemetry", Version: "v1", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(rec)
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, MinBytes: 1, MaxBytes: 2 << 20})
	defer reader.Close()
	w := &Worker{store: s, compensation: s, tdengine: td, telemetryReader: reader}
	for i := 0; i < 2; i++ {
		if err = writer.WriteMessages(ctx, kafka.Message{Key: []byte("d"), Value: raw}); err != nil {
			t.Fatal(err)
		}
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := w.handleTelemetry(ctx, []kafka.Message{msg}); err == nil {
				t.Fatal("committed without DLQ")
			}
			stored, err := telemetrypg.ReadReceipt(ctx, s.db, rec)
			if err != nil || stored.Pending() || stored.Rejection != "timestamp_range" || stored.DeadLetterSent {
				t.Fatalf("missing durable quarantine: %+v err=%v", stored.SinkState, err)
			}
			w.dlqWriter = newDeadLetterWriter(brokers, dlq)
			defer w.dlqWriter.Close()
		}
		if err := w.handleTelemetry(ctx, []kafka.Message{msg}); err != nil {
			t.Fatal(err)
		}
	}
	stored, err := telemetrypg.ReadReceipt(ctx, s.db, rec)
	if err != nil || !stored.DeadLetterSent || stored.Rejection != "timestamp_range" {
		t.Fatalf("missing DLQ confirmation: %+v err=%v", stored.SinkState, err)
	}
	conn, err := kafka.DialLeader(ctx, "tcp", brokers[0], dlq, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if end, err := conn.ReadLastOffset(); err != nil || end != 1 {
		t.Fatalf("dead letters=%d err=%v", end, err)
	}
}

// An already queued burst should cost one PostgreSQL completion transaction.
// A failed DLQ publish still fences the rest of the lane.
func TestQueuedTelemetryCompletesOnlySuccessfulPrefix(t *testing.T) {
	s := isolatedPostgresStore(t)
	td := shortRetentionWriter(t)
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	var input []kafka.Message
	for _, id := range []string{"a", "b", "bad", "c"} {
		if id == "bad" {
			input = append(input, kafka.Message{Value: []byte("{")})
			continue
		}
		rec, err := s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: id, Type: "temp", Version: "v1", Ts: time.Now().UnixMilli(), Payload: []byte("{}")})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		input = append(input, kafka.Message{Value: raw})
	}
	if err := writer.WriteMessages(ctx, input...); err != nil {
		t.Fatal(err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20})
	defer reader.Close()
	worker := Worker{store: s, compensation: s, tdengine: td, telemetryReader: reader}
	var queued []kafka.Message
	for range input {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		queued = append(queued, msg)
	}
	deliveryErr := worker.handleTelemetry(ctx, queued)
	if deliveryErr == nil || ctx.Err() != nil {
		t.Fatalf("expected DLQ failure, got %v", deliveryErr)
	}
	var ids string
	var transactions int
	if err := s.db.QueryRowContext(ctx, "SELECT string_agg(msg_id,',' ORDER BY msg_id), count(distinct xmin::text) FROM telemetry_records WHERE tdengine_written").Scan(&ids, &transactions); err != nil {
		t.Fatal(err)
	}
	if ids != "a,b" || transactions != 1 {
		t.Fatalf("completed=%q transactions=%d", ids, transactions)
	}
	lag, err := consumerLag(ctx, &kafka.Client{Addr: kafka.TCP(brokers...)}, reader.Config())
	if err != nil || lag != 2 {
		t.Fatalf("uncommitted=%d err=%v", lag, err)
	}
}

func TestQueuedReceiptsShareOneSinkRequest(t *testing.T) {
	s := isolatedPostgresStore(t)
	sinkMetrics := instrument.NewMetrics()
	td, inspect, database := shortRetentionFixture(t, sinkMetrics)
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	var input []kafka.Message
	ts := time.Now().UnixMilli()
	for _, id := range []string{"a", "b", "c"} {
		_, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: id, ProductID: "energy-storage", Secret: "example-device-secret"})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: id, MsgID: "sample", Type: "temp", Version: "v1", Ts: ts, Payload: []byte(`{"soc":50}`)})
		if err != nil {
			t.Fatal(err)
		}
		// Kafka is a notification. Only the stored sample is authoritative.
		rec.Payload = []byte(`{"soc":10}`)
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		input = append(input, kafka.Message{Value: raw})
	}
	if err := writer.WriteMessages(ctx, input...); err != nil {
		t.Fatal(err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20})
	defer reader.Close()
	worker := Worker{store: s, compensation: s, tdengine: td, telemetryReader: reader, metrics: sinkMetrics}
	for i := range input {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		input[i] = msg
	}
	if err := worker.handleTelemetry(ctx, input); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := inspect.QueryRowContext(ctx, "SELECT count(*) FROM "+database+".telemetry_points WHERE reading=50").Scan(&count); err != nil || count != 3 {
		t.Fatalf("stored measurements=%d err=%v", count, err)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM telemetry_records WHERE tdengine_written").Scan(&count); err != nil || count != 3 {
		t.Fatalf("confirmed=%d err=%v", count, err)
	}
	metrics := scrapeMetrics(t, sinkMetrics)
	if !strings.Contains(metrics, `iot_device_worker_total{kind="telemetry_batch",result="hit"} 1`+"\n") || !strings.Contains(metrics, `iot_device_worker_total{kind="telemetry_batch_rows",result="hit"} 3`+"\n") {
		t.Fatal("expected one bulk attempt covering three records")
	}
	// Already marked receipts fall back to the ordered path without writing again.
	if err := worker.handleTelemetry(ctx, input); err != nil {
		t.Fatal(err)
	}
	metrics = scrapeMetrics(t, sinkMetrics)
	if !strings.Contains(metrics, `iot_device_worker_total{kind="telemetry_batch",result="receipt_miss"} 1`+"\n") || !strings.Contains(metrics, `iot_device_worker_total{kind="telemetry_receipt",result="reread"} 3`+"\n") {
		t.Fatal("expected a single receipt miss and three individual reads")
	}
	if !strings.Contains(metrics, `iot_tdengine_write_total{result="ok"} 3`+"\n") {
		t.Fatal("the throughput dashboard must count all three envelopes")
	}
	if !strings.Contains(metrics, `iot_pipeline_duration_seconds_count{stage="tdengine_write"} 1`+"\n") {
		t.Fatal("expected one TDengine request for the queued receipts")
	}

	if _, err := s.db.Exec("UPDATE telemetry_records SET tdengine_written=false; ALTER TABLE telemetry_records ADD CONSTRAINT fail_marker CHECK (NOT tdengine_written)"); err != nil {
		t.Fatal(err)
	}
	worker.metrics = instrument.NewMetrics()
	if worker.writePendingBatch(ctx, input) != "hit" {
		t.Fatal("failed confirmation must leave the batch for compensation")
	}
	got := scrapeMetrics(t, worker.metrics)
	for _, metric := range []string{`iot_device_worker_total{kind="telemetry",result="mark_error"} 3`, `iot_device_worker_total{kind="telemetry",result="ok"} 0`} {
		if !strings.Contains(got, metric+"\n") {
			t.Errorf("missing %s", metric)
		}
	}
}

func TestCompensateSameMillisecondBatch(t *testing.T) {
	s := isolatedPostgresStore(t)
	sink, inspect, database := shortRetentionFixture(t, nil)
	_, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT 't','d',i::text,$1,'test','v1','{}',now()-interval '3 minutes' FROM generate_series(1,128)i`, time.Now().UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := s.ClaimUnwrittenTelemetry(t.Context(), 0, 0, nil, 128)
	if err != nil || len(rows) != 128 {
		t.Fatalf("claimed=%d err=%v", len(rows), err)
	}
	worker := &Worker{store: s, compensation: s, tdengine: sink}
	if !worker.compensateTelemetryRows(t.Context(), rows, s) {
		t.Fatal("compensation stalled")
	}
	var total, transactions int
	if err := s.db.QueryRow("SELECT count(*), count(distinct xmin::text) FROM telemetry_records WHERE tdengine_written").Scan(&total, &transactions); err != nil || total != 128 || transactions != 1 {
		t.Fatalf("written=%d transactions=%d err=%v", total, transactions, err)
	}
	if err := inspect.QueryRow("SELECT count(*) FROM " + database + ".telemetry").Scan(&total); err != nil || total != 128 {
		t.Fatalf("stored=%d err=%v", total, err)
	}
}

// Simulate a Worker disappearing between a successful sink write and the
// PostgreSQL completion mark. A replacement starts with a fresh scan cursor.
func TestCompensationRestartAcrossPages(t *testing.T) {
	s := isolatedPostgresStore(t)
	sink, inspect, database := shortRetentionFixture(t, nil)
	const count = 2*telemetry.MaxClaimSize + 1
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT 't','d',i::text,$1,'test','v1','{}',now()-interval '3 minutes' FROM generate_series(1,$2::int)i`, time.Now().UnixMilli(), count); err != nil {
		t.Fatal(err)
	}
	first, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, nil, telemetry.MaxClaimSize)
	if err != nil || len(first) != telemetry.MaxClaimSize {
		t.Fatalf("initial claim=%d err=%v", len(first), err)
	}
	if err := sink.WriteBatch(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE telemetry_records SET compensation_until=now()-interval '1 second' WHERE compensation_until IS NOT NULL"); err != nil {
		t.Fatal(err)
	}
	replacement := &Worker{store: s, compensation: s, tdengine: sink, metrics: instrument.NewMetrics()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		replacement.compensateUnwrittenTelemetry(ctx)
	}()
	defer func() { cancel(); <-done }()
	for {
		var written int
		if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM telemetry_records WHERE tdengine_written").Scan(&written); err != nil {
			t.Fatal(err)
		}
		if written == count {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("recovered only %d/%d receipts", written, count)
		case <-time.After(50 * time.Millisecond):
		}
	}
	var total int
	if err := inspect.QueryRowContext(ctx, "SELECT count(*) FROM "+database+".telemetry").Scan(&total); err != nil || total != count {
		t.Fatalf("sink rows=%d want=%d err=%v", total, count, err)
	}
}
