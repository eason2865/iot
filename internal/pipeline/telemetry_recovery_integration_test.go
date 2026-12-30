package pipeline

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	telemetrypg "iot/internal/telemetry/postgres"
)

func TestKafkaTelemetryRequiresOriginalReceiveTime(t *testing.T) {
	s := isolatedPostgresStore(t)
	brokers, topic := regressionKafkaTopic(t)
	_, dlqTopic := regressionKafkaTopic(t)
	received := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Microsecond)
	rec := telemetry.Record{MsgID: "historical", TenantID: "t", DeviceID: "d", Ts: received.UnixMilli(), Type: "temp", Version: "v1", Payload: []byte(`{}`), ReceivedAt: received}
	value, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
	defer writer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	missing := []byte(`{"msgId":"missing","tenantId":"t","deviceId":"d","ts":1,"type":"temp","version":"v1","payload":{}}`)
	if err = writer.WriteMessages(ctx, kafka.Message{Value: missing}, kafka.Message{Value: value}); err != nil {
		t.Fatal(err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6, MaxWait: 100 * time.Millisecond})
	defer func() {
		_ = reader.Close()
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := &kafka.Client{Addr: kafka.TCP(brokers...)}
		_, _ = client.DeleteGroups(cleanup, &kafka.DeleteGroupsRequest{GroupIDs: []string{topic}})
	}()
	dlqWriter := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: dlqTopic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
	defer dlqWriter.Close()
	w := &Worker{store: s, telemetryReader: reader, dlqWriter: dlqWriter}
	done := make(chan error, 1)
	go func() { done <- w.consumeTelemetry(ctx) }()
	defer func() { cancel(); <-done }()
	dlq := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: dlqTopic, Partition: 0, MinBytes: 1, MaxBytes: 10e6})
	defer dlq.Close()
	msg, err := dlq.ReadMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var item DeadLetter
	if err := json.Unmarshal(msg.Value, &item); err != nil {
		t.Fatal(err)
	}
	if item.Stage != contracts.StageTelemetryDecode || item.SourceTopic != topic || item.ValueBase64 != base64.StdEncoding.EncodeToString(missing) {
		t.Fatalf("record missing receivedAt was not retained in the decode DLQ: %+v", item)
	}
	var stored []telemetry.Record
	for ctx.Err() == nil {
		stored, _, err = s.ListTelemetryPageContext(ctx, readmodel.PageRequest{TenantID: "t", DeviceID: "d"})
		if err != nil {
			t.Fatal(err)
		}
		if len(stored) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(stored) != 1 || stored[0].MsgID != rec.MsgID || !stored[0].ReceivedAt.Equal(received) {
		t.Fatalf("historical receive time was replaced: %+v, want %s", stored, received)
	}
	status, err := s.GetDeviceStatusContext(ctx, "t", "d")
	if err != nil || status.Online || !status.LastSeenAt.Equal(received) {
		t.Fatalf("historical recovery refreshed device liveness: %+v, err=%v", status, err)
	}
}

func TestConcurrentTelemetryCannotRegressDeviceState(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "battery", ProductID: "energy-storage", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	key := time.Now().UnixNano()
	// Block the older transaction after its receive time has been captured but
	// before it reaches device_state. The newer transaction can commit first.
	_, err := s.db.ExecContext(ctx, fmt.Sprintf(`CREATE FUNCTION delay_old() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF NEW.msg_id='old' THEN PERFORM pg_advisory_xact_lock(%d); END IF; RETURN NEW; END $$;
 CREATE TRIGGER delay_old BEFORE INSERT ON telemetry_records FOR EACH ROW EXECUTE FUNCTION delay_old()`, key))
	if err != nil {
		t.Fatal(err)
	}
	lock, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, key); err != nil {
		t.Fatal(err)
	}
	env := contracts.Envelope{MsgID: "old", TenantID: "t", DeviceID: "battery", Ts: time.Now().UnixMilli(), Type: "temp", Version: "v1", Payload: []byte(`{"soc":20,"activePowerKw":10}`)}
	done := make(chan error, 1)
	go func() { _, err := s.RecordTelemetryContext(ctx, env); done <- err }()
	var waiting bool
	for ctx.Err() == nil {
		if err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks
 WHERE locktype='advisory' AND classid=($1::bigint >> 32)::oid
 AND objid=($1::bigint & 4294967295)::oid AND NOT granted)`, key).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !waiting {
		t.Fatal("older transaction did not reach delay trigger")
	}
	newEnv := env
	newEnv.MsgID = "new"
	newEnv.Payload = []byte(`{"soc":80}`)
	newer, err := s.RecordTelemetryContext(ctx, newEnv)
	if err != nil {
		t.Fatal(err)
	}
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	var seen time.Time
	var msg string
	if err = s.db.QueryRowContext(ctx, `SELECT last_seen_at,last_msg_id FROM device_state WHERE tenant_id='t' AND device_id='battery'`).Scan(&seen, &msg); err != nil {
		t.Fatal(err)
	}
	if msg != "new" || !seen.Equal(newer.ReceivedAt.Truncate(time.Microsecond)) {
		t.Fatalf("late older transaction regressed state: time=%s msg=%s, newer=%s", seen, msg, newer.ReceivedAt)
	}
	// The older transaction still has the latest value of the omitted metric.
	var soc, power float64
	if err := s.db.QueryRowContext(ctx, `SELECT max(value) FILTER (WHERE metric='soc'), max(value) FILTER (WHERE metric='activePowerKw')
        FROM device_metric_latest WHERE tenant_id='t' AND device_id='battery'`).Scan(&soc, &power); err != nil || soc != 80 || power != 10 {
		t.Fatalf("latest soc=%v power=%v err=%v", soc, power, err)
	}
}

type capturedTelemetry struct {
	noopPublisher
	records []telemetry.Record
}

func (p *capturedTelemetry) PublishTelemetry(_ context.Context, r telemetry.Record) error {
	p.records = append(p.records, r)
	return nil
}

func TestArchivedTelemetryDuplicateStopsAtReceipt(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	p := new(capturedTelemetry)
	bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://localhost:1", AdmitTelemetry: s.AdmitTelemetryContext}, p, nil)
	defer bridge.stop()
	msg := telemetryBridgeMessage(t)
	for i := 1; i <= 2; i++ {
		bridge.processMessage(msg, true)
		if msg.acked.Load() != int32(i) || len(p.records) != i || p.records[i-1].ReceiptID != p.records[0].ReceiptID {
			t.Fatal("online duplicate must republish the original receipt")
		}
	}
	event, err := json.Marshal(p.records[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec(`UPDATE telemetry_records SET tdengine_written=true,received_at=received_at-interval '40 days';
 UPDATE telemetry_receipts SET received_at=received_at-interval '40 days'`); err != nil {
		t.Fatal(err)
	}
	if n, err := telemetrypg.ArchiveBatch(ctx, s.db, verifiedSink{}, 30); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	bridge.processMessage(msg, true)
	if msg.acked.Load() != 3 || len(p.records) != 2 {
		t.Fatalf("archived duplicate: acks=%d publications=%d", msg.acked.Load(), len(p.records))
	}
	state, err := s.MarkTelemetryTDengineRejected(ctx, p.records[0], "late_rejection")
	if err != nil || !state.TDengineWritten || state.Rejection != "" {
		t.Fatalf("stale rejection overrode completed archive: %+v err=%v", state, err)
	}
	// A Kafka event published before eviction may also arrive afterwards.
	sink, reader := new(batchSink), new(commitCount)
	worker := Worker{store: s, compensation: s, tdengine: sink, telemetryReader: reader}
	if err = worker.handleTelemetry(ctx, []kafka.Message{{Value: event}}); err != nil || sink.writes != 0 || reader.n != 1 {
		t.Fatalf("late delivery: sink writes=%d commits=%d err=%v", sink.writes, reader.n, err)
	}
}

func TestReplayUsesReceiptAfterRetirement(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	env := contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: "accepted", Ts: time.Now().UnixMilli(), Type: "temp", Version: "v1", Payload: []byte(`{"v":1}`)}
	rec, err := s.RecordTelemetryContext(ctx, env)
	if err != nil {
		t.Fatal(err)
	}
	if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "retired"}); err != nil {
		t.Fatal(err)
	}
	rec.Payload = []byte(`{"v":2}`)
	rec.TDengineWritten = true
	for _, written := range []bool{false, true} {
		stored, err := s.RestoreTelemetryContext(ctx, rec)
		var payload struct{ V int }
		if !telemetry.IsDuplicate(err) || json.Unmarshal(stored.Payload, &payload) != nil || payload.V != 1 || stored.TDengineWritten != written {
			t.Fatalf("receipt=%+v err=%v", stored, err)
		}
		if !written {
			if err = s.MarkTelemetryTDengineWrittenContext(ctx, stored); err != nil {
				t.Fatal(err)
			}
		}
	}
	state, err := s.GetDeviceStatusContext(ctx, "t", "d")
	if err != nil || state.Online || !state.LastSeenAt.IsZero() {
		t.Fatalf("replay changed device state: %+v %v", state, err)
	}
	rec.MsgID = "not-received"
	if _, err = s.RestoreTelemetryContext(ctx, rec); !contracts.IsNotFound(err) {
		t.Fatalf("accepted new telemetry on retired device: %v", err)
	}
	if _, err = s.RecordTelemetryContext(ctx, env); !contracts.IsNotFound(err) {
		t.Fatalf("public ingress bypassed admission: %v", err)
	}
}

func TestRestoredPayloadMatchesCompensation(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	// A zero-age claim still excludes receipts ahead of the database clock.
	var receivedAt time.Time
	if err := s.db.QueryRowContext(ctx, "SELECT statement_timestamp()").Scan(&receivedAt); err != nil {
		t.Fatal(err)
	}
	rec := telemetry.Record{
		MsgID: "normalized", TenantID: "t", DeviceID: "d", Type: "telemetry", Version: "v1",
		Ts: receivedAt.UnixMilli(), ReceivedAt: receivedAt, Payload: json.RawMessage(`{"z":1,"a":2.00}`),
	}
	first, err := s.RestoreTelemetryContext(ctx, rec)
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, []string{"t"}, 1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("claims=%d err=%v", len(rows), err)
	}
	if string(first.Payload) != string(rows[0].Payload) {
		t.Fatalf("first=%q compensation=%q", first.Payload, rows[0].Payload)
	}
}

func TestRecoveryRejectsIncompleteRecordsBeforeUpdatingState(t *testing.T) {
	s := isolatedPostgresStore(t)
	for _, field := range []string{"msgId", "type", "version", "ts", "tenantId", "deviceId", "payload", "receivedAt"} {
		in := map[string]any{"msgId": "bad", "tenantId": "t", "deviceId": "d", "type": "telemetry", "version": "v1", "payload": map[string]int{"temp": 1}, "ts": time.Now().UnixMilli(), "receivedAt": time.Now().UTC()}
		delete(in, field)
		raw, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := telemetry.Decode(raw); err == nil {
			t.Fatalf("decoder accepted missing %s", field)
		}
		var rec telemetry.Record
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatal(err)
		}
		if _, err := s.RestoreTelemetryContext(t.Context(), rec); err == nil {
			t.Fatalf("store accepted missing %s", field)
		}
	}
	var samples, seen int
	if err := s.db.QueryRow(`SELECT (SELECT count(*) FROM telemetry_records),(SELECT count(*) FROM device_state WHERE last_seen_at IS NOT NULL)`).Scan(&samples, &seen); err != nil || samples != 0 || seen != 0 {
		t.Fatalf("samples=%d seen=%d err=%v", samples, seen, err)
	}
}

// Simulate a row lock outlasting the MQTT inbox attempt while Kafka is starting.
// The retry must carry the original admission, even across a complete disable/enable cycle.
func TestInboxRetryCannotAdoptNewActivation(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	lock, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.ExecContext(ctx, "SELECT 1 FROM devices WHERE tenant_id='t' AND device_id='d' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	initial := s.AdmitTelemetryContext(attempt, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "blocked", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte("{}")})
	cancel()
	old, err := initial.Record, initial.Err
	if initial.Outcome != telemetry.Retry || err == nil || old.ReceivedAt.IsZero() || old.Backfill {
		t.Fatalf("lost original snapshot: %+v %v", old, err)
	}
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"disabled", "active"} {
		if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: state}); err != nil {
			t.Fatal(err)
		}
	}
	retried := s.AdmitTelemetryContext(ctx, old)
	retry, err := retried.Record, retried.Err
	if retried.Outcome != telemetry.Stored || err != nil || !retry.Backfill || !retry.ReceivedAt.Equal(old.ReceivedAt) || retry.ActivationVersion != old.ActivationVersion {
		t.Fatalf("retry: %+v %v", retry, err)
	}
	status, err := s.GetDeviceStatusContext(ctx, "t", "d")
	if err != nil || status.Online || !status.LastSeenAt.IsZero() {
		t.Fatalf("reactivation: %+v %v", status, err)
	}
	fresh, err := s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: "fresh", Ts: old.Ts, Type: "telemetry", Version: "v1", Payload: old.Payload})
	if err != nil || fresh.ActivationVersion != old.ActivationVersion+1 {
		t.Fatalf("new sample: %+v %v", fresh, err)
	}
	status, err = s.GetDeviceStatusContext(ctx, "t", "d")
	if err != nil || !status.Online || !status.LastSeenAt.Equal(fresh.ReceivedAt) {
		t.Fatalf("fresh: %+v %v", status, err)
	}
}

func TestInboxWithoutSnapshotRecoversAsHistory(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	offline, cancel := context.WithCancel(ctx)
	cancel()
	result := s.AdmitTelemetryContext(offline, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "offline", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte("{}")})
	rec, err := result.Record, result.Err
	if result.Outcome != telemetry.Retry || err == nil || !rec.Backfill || rec.ReceivedAt.IsZero() {
		t.Fatalf("fallback: %+v %v", rec, err)
	}
	if _, err = s.RestoreTelemetryContext(ctx, rec); err != nil {
		t.Fatal(err)
	}
	status, err := s.GetDeviceStatusContext(ctx, "t", "d")
	if err != nil || status.Online || !status.LastSeenAt.IsZero() {
		t.Fatalf("offline sample affected liveness: %+v %v", status, err)
	}
}

func TestDisabledIngressNeverEntersRecovery(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	for _, withdraw := range []device.Update{{Lifecycle: "disabled"}, {Revoke: true}} {
		if err := updateCurrentDevice(ctx, s, "t", "d", withdraw); err != nil {
			t.Fatal(err)
		}
		result := s.AdmitTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "denied", Type: "telemetry", Version: "v1", Ts: time.Now().UnixMilli(), Payload: []byte("{}")})
		denied, err := result.Record, result.Err
		if result.Outcome != telemetry.Denied || !errors.Is(err, telemetry.ErrDeviceUnavailable) || !denied.ReceivedAt.IsZero() {
			t.Fatalf("recoverable denial: %+v %v", denied, err)
		}
		pub := &blockingBridgePublisher{entered: make(chan struct{}), release: make(chan struct{})}
		close(pub.release)
		bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://127.0.0.1:1", AdmitTelemetry: s.AdmitTelemetryContext}, pub, nil)
		msg := telemetryBridgeMessage(t)
		bridge.processMessage(msg, true)
		bridge.stop()
		if msg.acked.Load() != 1 {
			t.Fatal("explicit denial was retried")
		}
		select {
		case <-pub.entered:
			t.Fatal("denied sample published")
		default:
		}
		if err := updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "active", Secret: "another-test-secret"}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.RestoreTelemetryContext(ctx, denied); err == nil {
			t.Fatal("restored a denied sample")
		}
	}
}

// An earlier completed record may be checkpointed, but a failed DLQ publish
// must keep its own offset and everything behind it available after restart.
func TestTelemetryCheckpointStopsAtFailedRecord(t *testing.T) {
	brokers, topic := regressionKafkaTopic(t)
	_, commands := regressionKafkaTopic(t)
	_, dlq := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	w := NewWorker(WorkerConfig{KafkaBrokers: brokers, KafkaGroupID: topic, TelemetryTopic: topic, CommandTopic: commands, DLQTopic: dlq}, nil, nil, nil)
	defer w.acks.cancel()
	defer w.dlqWriter.Close()
	if err := w.prepareConsumers(ctx); err != nil {
		t.Fatal(err)
	}
	defer w.commandReader.Close()
	defer w.telemetryReader.Close()
	cfg := w.telemetryReader.Config()
	if cfg.CommitInterval <= 0 || cfg.CommitInterval > time.Second || w.commandReader.Config().CommitInterval != 0 {
		t.Fatal("expected short interval checkpoints for telemetry only")
	}
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, _ = client.DeleteGroups(cleanup, &kafka.DeleteGroupsRequest{GroupIDs: []string{cfg.GroupID}})
	}()
	// Without a DLQ writer the malformed second record cannot be acknowledged.
	w.dlqWriter = nil
	now := time.Now().UTC()
	rec := telemetry.Record{MsgID: "first", TenantID: "t", DeviceID: "d", Ts: now.UnixMilli(), Type: "temp", Version: "v1", Payload: []byte("{}"), ReceivedAt: now}
	value, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	if err := writer.WriteMessages(ctx, kafka.Message{Value: value}, kafka.Message{Value: []byte("{")}, kafka.Message{Value: value}); err != nil {
		t.Fatal(err)
	}
	if err := w.consumeTelemetry(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("expected DLQ failure: %v", err)
	}
	if err := w.telemetryReader.Close(); err != nil {
		t.Fatal(err)
	}
	lag, err := consumerLag(ctx, client, cfg)
	if err != nil || lag != 2 {
		t.Fatalf("expected two uncommitted messages, lag=%d err=%v", lag, err)
	}
}

func TestReplayLocatesOriginalMonth(t *testing.T) {
	ctx, s := t.Context(), isolatedPostgresStore(t)
	rec := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "across-months", ReceivedAt: time.Now().UTC()}
	if _, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at)
        VALUES ('t','d','across-months',1,'telemetry','v1',date_trunc('month',now(),'UTC')-interval '1 second')`); err != nil {
		t.Fatal(err)
	}
	stored, err := telemetrypg.ReadReceipt(ctx, s.db, rec)
	if err != nil || stored.ReceiptID == 0 || stored.ReceivedAt.UTC().Month() == rec.ReceivedAt.UTC().Month() {
		t.Fatal(stored, err)
	}
	stale := stored
	stale.ReceivedAt = rec.ReceivedAt
	if err = telemetrypg.MarkWritten(ctx, s.db, stale); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale receipt: %v", err)
	}
	if err = telemetrypg.MarkWritten(ctx, s.db, stored); err != nil {
		t.Fatal(err)
	}
	again, err := telemetrypg.ReadReceipt(ctx, s.db, rec)
	if err != nil || !again.TDengineWritten {
		t.Fatal(again, err)
	}
}

func TestBatchCompletionChecksReceiptIdentityAcrossMonths(t *testing.T) {
	ctx, s := t.Context(), isolatedPostgresStore(t)
	if _, err := s.db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at)
 VALUES ('t','d','previous',1,'telemetry','v1',date_trunc('month',now(),'UTC')-interval '1 second'),
        ('t','d','current',2,'telemetry','v1',now())`); err != nil {
		t.Fatal(err)
	}
	read := func(id string) telemetry.Record {
		t.Helper()
		rec, err := telemetrypg.ReadReceipt(ctx, s.db, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: id})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	previous, current := read("previous"), read("current")
	wrong := previous
	wrong.TenantID = "other"
	if err := telemetrypg.MarkWritten(ctx, s.db, current, wrong); !errors.Is(err, sql.ErrNoRows) || read("previous").TDengineWritten {
		t.Fatalf("mismatched identity: %v", err)
	}
	if err := telemetrypg.MarkWritten(ctx, s.db, previous, current); err != nil || !read("previous").TDengineWritten || !read("current").TDengineWritten {
		t.Fatalf("cross-month completion: %v", err)
	}
}

// A burst from the same tenant should not serialize behind its ninth sample.
func TestMinuteCountersAllowConcurrentReceipts(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const insert = `INSERT INTO telemetry_records(id,tenant_id, device_id,msg_id,ts,type,version,received_at)
 VALUES ($1,'t',$2,$2,1,'telemetry','v1','2026-01-01 00:00:01+00')`
	if _, err = tx.ExecContext(ctx, insert, 1, "first"); err != nil {
		t.Fatal(err)
	}
	other, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback()
	if _, err = other.ExecContext(ctx, "SET LOCAL lock_timeout='500ms'"); err != nil {
		t.Fatal(err)
	}
	if _, err = other.ExecContext(ctx, insert, 9, "ninth"); err != nil {
		t.Fatal(err)
	}
	if err = other.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var sum int
	if err = s.db.QueryRowContext(ctx, "SELECT sum(samples) FROM telemetry_minutes WHERE tenant_id='t'").Scan(&sum); err != nil || sum != 2 {
		t.Fatalf("samples=%d err=%v", sum, err)
	}
}

// Hold the sole connection until every admission is waiting for it. A second
// checkout between stamping and saving would put each sample back in line.
func TestInboxQueuesOncePerAdmission(t *testing.T) {
	s := isolatedPostgresStore(t)
	s.db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	held, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	const n = 12
	before := s.db.Stats().WaitCount
	results := make(chan telemetry.Admission, n)
	for i := range n {
		go func() {
			results <- s.AdmitTelemetryContext(ctx, telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: fmt.Sprintf("queued-%d", i), Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte("{}")})
		}()
	}
	for s.db.Stats().WaitCount-before < n {
		select {
		case <-ctx.Done():
			t.Fatal("admissions did not reach the pool")
		case <-time.After(time.Millisecond):
		}
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	for range n {
		result := <-results
		if result.Outcome != telemetry.Stored || result.Record.Backfill || result.Record.ReceivedAt.IsZero() {
			t.Errorf("unexpected receipt: %+v", result)
		}
	}
	if got := s.db.Stats().WaitCount - before; got != n {
		t.Fatalf("%d samples queued %d times, want %d", n, got, n)
	}
}

func TestInboxRetryPreservesSnapshotWhenPoolUnavailable(t *testing.T) {
	s := isolatedPostgresStore(t)
	now := time.Now().UTC()
	original := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "retry", Ts: now.UnixMilli(), ReceivedAt: now, ActivationVersion: 1, Type: "telemetry", Version: "v1", Payload: []byte("{}")}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	retry := s.AdmitTelemetryContext(ctx, original)
	if retry.Outcome != telemetry.Retry || !errors.Is(retry.Err, context.Canceled) || !retry.Record.ReceivedAt.Equal(now) || retry.Record.ActivationVersion != original.ActivationVersion || retry.Record.Backfill {
		t.Fatalf("lost snapshot while acquiring a connection: %+v", retry)
	}
}

func TestConcurrentInboxIdentityHasOneWinner(t *testing.T) {
	s := isolatedPostgresStore(t)
	const n = 12
	results := make(chan telemetry.Admission, n)
	for i := range n {
		go func() {
			results <- s.AdmitTelemetryContext(t.Context(), telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: "same", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(fmt.Sprintf(`{"reading":%d}`, i))})
		}()
	}
	var first telemetry.Record
	stored := 0
	for range n {
		result := <-results
		switch result.Outcome {
		case telemetry.Stored:
			stored++
		case telemetry.Duplicate:
		default:
			t.Errorf("unexpected result: %+v", result)
		}
		rec := result.Record
		if first.ReceiptID == 0 {
			first = rec
		}
		if rec.ReceiptID == 0 || rec.ReceiptID != first.ReceiptID || !rec.ReceivedAt.Equal(first.ReceivedAt) || string(rec.Payload) != string(first.Payload) {
			t.Errorf("different receipts: %+v and %+v", first, rec)
		}
	}
	if stored != 1 {
		t.Fatalf("stored %d copies", stored)
	}
}
