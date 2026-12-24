package acceptance_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	_ "github.com/taosdata/driver-go/v3/taosRestful"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/instrument"
	"iot/internal/pgstore"
	"iot/internal/pipeline"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
	"iot/internal/telemetry/tdengine"
)

func TestE2ESchemeTelemetryCommandAck(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("set IOT_E2E=1 to run the end-to-end local stack test")
	}

	testDeviceDelivery(t, fmt.Sprintf("tenant-%d", time.Now().UnixNano()), true)
}

// The release runner calls these phases against the same isolated deployment.
func TestColdStartCoreWithoutKafka(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires the cold-start release stack")
	}
	base := e2eManagementURL()
	e2eCreateTenant(t, base, "cold-core", "Cold start")
	e2eCreateDevice(t, base, "cold-core", "meter", "product-x")
	client := mustMQTTDeviceClient(t, os.Getenv("EMQX_URL"), "cold-auth", "cold-core", "meter")
	defer client.Disconnect(250)
	var created command.Record
	e2ePostJSON(t, base+"/api/v1/tenants/cold-core/devices/meter/commands", map[string]any{"payload": map[string]any{"switch": "on"}}, &created)
	var got command.Record
	if err := e2eGetJSON(base+"/api/v1/tenants/cold-core/commands/"+created.ID, &got); err != nil || got.Status != contracts.CommandStatusCreated {
		t.Fatalf("command=%+v err=%v", got, err)
	}

	// No publisher is available. A short-lived command must be finalized
	// independently and must never be claimed after broker recovery.
	var queued command.Record
	e2ePostJSON(t, base+"/api/v1/tenants/cold-core/devices/meter/commands", map[string]any{"ttlSeconds": 1}, &queued)
	if queued.ExpiresAt.Sub(queued.CreatedAt) != time.Second {
		t.Fatalf("wrong dispatch window: %+v", queued)
	}
	waitFor(t, 10*time.Second, func() bool {
		return e2eGetJSON(base+"/api/v1/tenants/cold-core/commands/"+queued.ID, &got) == nil && got.Status == contracts.CommandStatusExpired && got.ExpiresAt.Equal(queued.ExpiresAt)
	})
	// Seed a previously delivered command to simulate a Core restart with Kafka down.
	var expired command.Record
	e2ePostJSON(t, base+"/api/v1/tenants/cold-core/devices/meter/commands", map[string]any{"payload": map[string]any{"switch": "off"}}, &expired)
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE commands SET status='sent',deadline_at=now()-interval '10 minutes' WHERE id=$1`, expired.ID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		return e2eGetJSON(base+"/api/v1/tenants/cold-core/commands/"+expired.ID, &got) == nil && got.Status == contracts.CommandStatusTimeout
	})
}

func TestColdStartIngestorWithoutKafka(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires the cold-start release stack")
	}
	const tenant, device = "cold-ingestor", "meter"
	base := e2eManagementURL()
	e2eCreateTenant(t, base, tenant, tenant)
	e2eCreateDevice(t, base, tenant, device, "product-x")
	client := mustMQTTDeviceClient(t, os.Getenv("EMQX_URL"), "cold-ingestor-device", tenant, device)
	defer client.Disconnect(250)
	topic := contractsMustTopic(t, tenant, device, contracts.TopicSuffixTelemetry)
	publishMQTTJSON(t, client, topic, map[string]any{"msgId": "before-kafka", "tenantId": tenant, "deviceId": device, "ts": time.Now().UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]int{"temp": 21}})
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	waitFor(t, 10*time.Second, func() bool {
		var pending bool
		return db.QueryRow(`SELECT NOT tdengine_written FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND msg_id='before-kafka'`, tenant, device).Scan(&pending) == nil && pending
	})
	// Make the receipt eligible for the next compensation scan without a multi-minute wait.
	if _, err = db.Exec(`WITH moved AS (UPDATE telemetry_records SET received_at=now()-interval '3 minutes' WHERE tenant_id=$1 AND device_id=$2
 RETURNING tenant_id,device_id,msg_id,received_at)
 UPDATE telemetry_receipts r SET received_at=m.received_at FROM moved m
 WHERE (r.tenant_id,r.device_id,r.msg_id)=(m.tenant_id,m.device_id,m.msg_id)`, tenant, device); err != nil {
		t.Fatal(err)
	}
}

const coldDLQCount = 80

func coldDLQSample(i int) (string, string) {
	if i%2 == 0 {
		return fmt.Sprintf("incomplete-%d", i), contracts.StageMQTTDecode
	}
	return fmt.Sprintf(`{"msgId":"m-%d","tenantId":"cold-dlq","deviceId":"other","ts":1735689600000,"type":"telemetry","version":"v1","payload":{}}`, i), contracts.StageMQTTIdentity
}

func TestColdStartDeadLettersLeaveInboxAvailable(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires Kafka to remain offline")
	}
	const tenant, device = "cold-dlq", "meter"
	base := e2eManagementURL()
	e2eCreateTenant(t, base, tenant, tenant)
	e2eCreateDevice(t, base, tenant, device, "product-x")
	client := mustMQTTDeviceClient(t, os.Getenv("EMQX_URL"), "cold-dlq-meter", tenant, device)
	defer client.Disconnect(250)
	topic := contractsMustTopic(t, tenant, device, contracts.TopicSuffixTelemetry)
	for i := range coldDLQCount {
		value, _ := coldDLQSample(i)
		token := client.Publish(topic, 1, false, []byte(value))
		if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
			t.Fatalf("sample %d: %v", i, token.Error())
		}
	}
	publishMQTTJSON(t, client, topic, map[string]any{"msgId": "after-invalid", "tenantId": tenant, "deviceId": device, "ts": time.Now().UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]int{"n": 1}})
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	waitFor(t, 10*time.Second, func() bool {
		var queued, received int
		return db.QueryRow(`SELECT (SELECT count(*) FROM mqtt_dead_letter_outbox WHERE source_topic=$1),
			(SELECT count(*) FROM telemetry_records WHERE tenant_id=$2 AND device_id=$3 AND msg_id='after-invalid')`, topic, tenant, device).Scan(&queued, &received) == nil && queued == coldDLQCount && received == 1
	})
}

func TestColdStartDeadLettersReachKafkaAfterRestart(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires the preceding cold-start DLQ exercise")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: strings.Split(os.Getenv("KAFKA_BROKERS"), ","), Topic: "iot.dlq", GroupID: "release-cold-dlq", StartOffset: kafka.FirstOffset, MaxWait: time.Second})
	defer reader.Close()
	expected := make(map[string]string)
	for i := range coldDLQCount {
		value, stage := coldDLQSample(i)
		expected[value] = stage
	}
	topic := contractsMustTopic(t, "cold-dlq", "meter", contracts.TopicSuffixTelemetry)
	for len(expected) > 0 {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			t.Fatalf("%d dead letters missing: %v", len(expected), err)
		}
		var d pipeline.DeadLetter
		if err = json.Unmarshal(msg.Value, &d); err != nil {
			t.Fatal(err)
		}
		if d.SourceTopic != topic {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(d.ValueBase64)
		if err != nil {
			t.Fatal(err)
		}
		if stage, ok := expected[string(raw)]; ok {
			if stage != d.Stage || string(msg.Key) != topic || d.Error == "" || d.OccurredAt == "" {
				t.Fatalf("incomplete dead letter: %+v", d)
			}
			delete(expected, string(raw))
		}
	}
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return db.QueryRow(`SELECT count(*) FROM mqtt_dead_letter_outbox WHERE source_topic=$1`, topic).Scan(&n) == nil && n == 0
	})
}

func TestColdStartInboxRecoversAfterDeviceLock(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires Kafka to remain offline")
	}
	const tenant, device = "blocked-inbox", "meter"
	base := e2eManagementURL()
	e2eCreateTenant(t, base, tenant, tenant)
	e2eCreateDevice(t, base, tenant, device, "product-x")
	client := mustMQTTDeviceClient(t, os.Getenv("EMQX_URL"), "blocked-device", tenant, device)
	defer client.Disconnect(250)
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	topic := contractsMustTopic(t, tenant, device, contracts.TopicSuffixTelemetry)
	send := func(i int) {
		publishMQTTJSON(t, client, topic, map[string]any{"msgId": fmt.Sprintf("msg-%d", i), "tenantId": tenant, "deviceId": device, "ts": time.Now().UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]int{"n": i}})
	}
	waitRows := func(want int) {
		t.Helper()
		waitFor(t, 10*time.Second, func() bool {
			var n int
			return db.QueryRow(`SELECT count(*) FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2`, tenant, device).Scan(&n) == nil && n == want
		})
	}
	send(0)
	waitRows(1)
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var id string
	if err = tx.QueryRow(`SELECT device_id FROM devices WHERE tenant_id=$1 AND device_id=$2 FOR UPDATE`, tenant, device).Scan(&id); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 80; i++ {
		send(i)
	}
	time.Sleep(8 * time.Second) // Outlast the ingestor's five-second database attempt.
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for i := 81; i <= 85; i++ {
		send(i)
	}
	waitRows(86)
}

func TestColdStartOfflineAlarmWithoutEMQX(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires EMQX to remain offline")
	}
	const tenant = "broker-outage"
	dsn := os.Getenv("POSTGRES_DSN")
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err = store.CreateTenantContext(t.Context(), device.Tenant{ID: tenant, Name: tenant}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateDeviceContext(t.Context(), device.Device{TenantID: tenant, DeviceID: "meter", ProductID: productmodel.StorageProduct, Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`INSERT INTO fleet_rules(tenant_id, product_id, model_version, metric, threshold, direction, duration_seconds)
	SELECT tenant_id,product_id,model_version,'offline',0,'above',1 FROM devices WHERE tenant_id=$1 AND device_id='meter'`, tenant); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool {
		var n int
		return db.QueryRow(`SELECT count(*) FROM fleet_alarms a JOIN fleet_webhook_outbox o ON o.alarm_id=a.id
		WHERE a.tenant_id=$1 AND a.device_id='meter' AND o.event='opened'`, tenant).Scan(&n) == nil && n == 1
	})
}

func TestColdStartWorkerWithoutTDengine(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires the cold-start release stack")
	}
	testDeviceDelivery(t, "cold-worker", false)
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var dispatched bool
	if err = db.QueryRow(`SELECT count(*) FILTER (WHERE status IN ('published','sent','acked'))=1
 AND count(*) FILTER (WHERE status='expired' AND dispatch_attempts=0 AND delivery_attempt=0)=1
 FROM commands WHERE tenant_id='cold-core'`).Scan(&dispatched); err != nil || !dispatched {
		t.Fatalf("queued command did not resume: %v", err)
	}
	res, err := db.Exec(`WITH moved AS (UPDATE telemetry_records SET received_at=NOW()-interval '3 minutes' WHERE tenant_id='cold-worker' AND NOT tdengine_written
 RETURNING tenant_id,device_id,msg_id,received_at)
 UPDATE telemetry_receipts r SET received_at=m.received_at FROM moved m
 WHERE (r.tenant_id,r.device_id,r.msg_id)=(m.tenant_id,m.device_id,m.msg_id)`)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("pending receipts=%d, want 1", n)
	}
}

const outageTenant = "running-outage"
const outageDevice = "meter"

func TestPrepareRunningKafkaOutage(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires the release outage scenario")
	}
	base := e2eManagementURL()
	e2eCreateTenant(t, base, outageTenant, outageTenant)
	e2eCreateDevice(t, base, outageTenant, outageDevice, "product-x")
	var sent command.Record
	e2ePostJSON(t, base+"/api/v1/tenants/"+outageTenant+"/devices/"+outageDevice+"/commands", map[string]any{"payload": map[string]bool{"switch": true}}, &sent)
	waitFor(t, 15*time.Second, func() bool {
		var got command.Record
		return e2eGetJSON(base+"/api/v1/tenants/"+outageTenant+"/commands/"+sent.ID, &got) == nil && got.Status == contracts.CommandStatusSent
	})
}

func TestMQTTDuringRunningKafkaOutage(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires paused Kafka and a replacement worker")
	}
	client := mustMQTTDeviceClient(t, os.Getenv("EMQX_URL"), "outage-device", outageTenant, outageDevice)
	defer client.Disconnect(250)
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var id string
	if err = db.QueryRow(`SELECT id FROM commands WHERE tenant_id=$1 AND device_id=$2 AND status='sent'`, outageTenant, outageDevice).Scan(&id); err != nil {
		t.Fatal(err)
	}
	publishMQTTJSON(t, client, contractsMustTopic(t, outageTenant, outageDevice, contracts.TopicSuffixAck), map[string]any{"commandId": id, "status": "acked", "tenantId": outageTenant, "deviceId": outageDevice})
	waitFor(t, 10*time.Second, func() bool {
		var acked bool
		return db.QueryRow(`SELECT status='acked' AND result->>'status'='acked' FROM commands WHERE id=$1`, id).Scan(&acked) == nil && acked
	})
	topic := contractsMustTopic(t, outageTenant, outageDevice, contracts.TopicSuffixTelemetry)
	const count = 70 // Exceeds the default 64 Kafka publishers.
	for i := range count {
		publishMQTTJSON(t, client, topic, map[string]any{"msgId": fmt.Sprintf("outage-%d", i), "tenantId": outageTenant, "deviceId": outageDevice, "ts": time.Now().UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]int{"temp": i}})
	}
	waitFor(t, 15*time.Second, func() bool {
		var n int
		return db.QueryRow(`SELECT count(*) FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2`, outageTenant, outageDevice).Scan(&n) == nil && n == count
	})
}

func TestColdStartSinkRecovery(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires the cold-start release stack")
	}
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	waitFor(t, 75*time.Second, func() bool {
		var complete bool
		if err := db.QueryRow(`SELECT tdengine_written FROM telemetry_records WHERE tenant_id='cold-worker'`).Scan(&complete); err != nil || !complete {
			return false
		}
		n, err := tdengineTelemetryCount(os.Getenv("TDENGINE_DSN"), "cold-worker", "cold-worker-meter")
		if err != nil || n != 1 {
			return false
		}
		if err := db.QueryRow(`SELECT tdengine_written FROM telemetry_records WHERE tenant_id='cold-ingestor' AND msg_id='before-kafka'`).Scan(&complete); err != nil || !complete {
			return false
		}
		n, err = tdengineTelemetryCount(os.Getenv("TDENGINE_DSN"), "cold-ingestor", "meter")
		return err == nil && n == 1
	})
}

func testDeviceDelivery(t *testing.T, tenantID string, checkTimeSeries bool) {
	t.Helper()
	metrics := instrument.NewMetrics()

	kafkaBrokers := splitCSV(envOr("KAFKA_BROKERS", "localhost:9092"))
	emqxURL := envOr("EMQX_URL", "tcp://127.0.0.1:1883")
	tdengineDSN := envOr("TDENGINE_DSN", "root:taosdata@http(127.0.0.1:6041)/iot")

	publisher, err := pipeline.NewKafkaPublisher(pipeline.KafkaPublisherConfig{
		Brokers:        kafkaBrokers,
		TelemetryTopic: "iot.telemetry",
		CommandTopic:   "iot.command",
	}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	if publisher == nil {
		t.Fatal("NewKafkaPublisher() returned nil")
	}
	defer publisher.Close()

	baseURL := e2eManagementURL()
	deviceID := tenantID + "-meter"
	clientIDPrefix := fmt.Sprintf("iot-e2e-%d", time.Now().UnixNano())
	// Exercise the deployed ingestor and worker. Starting a second consumer
	// group against the same command table would intentionally double-deliver
	// pending events and cannot test the production group's redelivery guard.

	waitFor(t, 10*time.Second, func() bool {
		return mqttReachable(emqxURL)
	})

	e2eCreateTenant(t, baseURL, tenantID, "Tenant E2E")
	e2eCreateDevice(t, baseURL, tenantID, deviceID, "product-x")

	telemetryClient := mustMQTTDeviceClient(t, emqxURL, clientIDPrefix+"-telemetry", tenantID, deviceID)
	defer telemetryClient.Disconnect(250)
	telemetryTopic := contractsMustTopic(t, tenantID, deviceID, contracts.TopicSuffixTelemetry)
	telemetryPayload := map[string]any{
		"msgId":    fmt.Sprintf("msg-%d", time.Now().UnixNano()),
		"tenantId": tenantID,
		"deviceId": deviceID,
		"ts":       time.Now().UnixMilli(),
		"type":     "telemetry",
		"version":  "v1",
		"payload": map[string]any{
			"temp": 21.5,
		},
	}
	publishMQTTJSON(t, telemetryClient, telemetryTopic, telemetryPayload)

	waitFor(t, 60*time.Second, func() bool {
		var status device.DeviceStatus
		if err := e2eGetJSON(baseURL+"/api/v1/tenants/"+tenantID+"/devices/"+deviceID+"/status", &status); err != nil {
			return false
		}
		return status.Online && !status.LastSeenAt.IsZero()
	})

	waitFor(t, 60*time.Second, func() bool {
		var page struct {
			Items []telemetry.Record `json:"items"`
		}
		if err := e2eGetJSON(baseURL+"/api/v1/tenants/"+tenantID+"/devices/"+deviceID+"/telemetry", &page); err != nil {
			return false
		}
		return len(page.Items) >= 1
	})

	if checkTimeSeries {
		waitFor(t, 60*time.Second, func() bool {
			got, err := tdengineTelemetryCount(tdengineDSN, tenantID, deviceID)
			return err == nil && got >= 1
		})
	}

	commandClient := mustMQTTDeviceClient(t, emqxURL, clientIDPrefix+"-device", tenantID, deviceID)
	defer commandClient.Disconnect(250)
	commandTopic := contractsMustTopic(t, tenantID, deviceID, contracts.TopicSuffixCommand)
	receipts := make(chan string, 4)
	receiptTopic := contractsMustTopic(t, tenantID, deviceID, contracts.TopicSuffixAckReceipt)
	token := commandClient.Subscribe(receiptTopic, 1, func(_ mqtt.Client, msg mqtt.Message) {
		var r contracts.CommandReceipt
		if json.Unmarshal(msg.Payload(), &r) == nil {
			select {
			case receipts <- r.CommandID:
			default:
			}
		}
	})
	if !token.WaitTimeout(5*time.Second) || token.Error() != nil {
		t.Fatalf("subscribe ACK receipts: %v", token.Error())
	}
	commandCh := make(chan commandEnvelope, 1)
	commandToken := commandClient.Subscribe(commandTopic, 1, func(_ mqtt.Client, msg mqtt.Message) {
		var env commandEnvelope
		_ = json.Unmarshal(msg.Payload(), &env)
		select {
		case commandCh <- env:
		default:
		}
	})
	commandToken.Wait()
	if err := commandToken.Error(); err != nil {
		t.Fatalf("subscribe command topic error = %v", err)
	}

	var created command.Record
	e2ePostJSON(t, baseURL+"/api/v1/tenants/"+tenantID+"/devices/"+deviceID+"/commands", map[string]any{
		"payload": map[string]any{
			"switch": "on",
		},
	}, &created)

	gotCommand := waitForCommandEnvelope(t, commandCh)
	if !gotCommand.ExpiresAt.Equal(created.ExpiresAt) || created.ExpiresAt.Sub(created.CreatedAt) != 5*time.Minute {
		t.Fatalf("MQTT deadline=%s command=%+v", gotCommand.ExpiresAt, created)
	}
	if gotCommand.ID == "" {
		t.Fatalf("command downlink missing id: %+v", gotCommand)
	}
	if gotCommand.ID != created.ID {
		t.Fatalf("command downlink id = %q, want %q", gotCommand.ID, created.ID)
	}
	if gotCommand.TenantID != tenantID || gotCommand.DeviceID != deviceID {
		t.Fatalf("command downlink context mismatch: %+v", gotCommand)
	}

	ackClient := mustMQTTDeviceClient(t, emqxURL, clientIDPrefix+"-ack", tenantID, deviceID)
	defer ackClient.Disconnect(250)
	ackTopic := contractsMustTopic(t, tenantID, deviceID, contracts.TopicSuffixAck)
	publishMQTTJSON(t, ackClient, ackTopic, map[string]any{
		"commandId": gotCommand.ID,
		"tenantId":  tenantID,
		"deviceId":  deviceID,
		"status":    "acked",
	})

	select {
	case id := <-receipts:
		if id != created.ID {
			t.Fatalf("receipt %s", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("device did not receive committed result receipt")
	}
	waitFor(t, 60*time.Second, func() bool {
		var got command.Record
		if err := e2eGetJSON(baseURL+"/api/v1/tenants/"+tenantID+"/commands/"+created.ID, &got); err != nil {
			return false
		}
		return got.Status == contracts.CommandStatusAcked
	})
	// A replay of an already ACKed event must not reach the real device again.
	created.DispatchAttempts = 1
	if err := publisher.PublishCommand(context.Background(), created); err != nil {
		t.Fatal(err)
	}
	select {
	case duplicate := <-commandCh:
		t.Fatalf("ACKed command was delivered twice: %s", duplicate.ID)
	case <-time.After(3 * time.Second):
	}

}

func TestE2EDeviceReceiptsDistinguishRejectedSamples(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("requires the release stack")
	}
	base := e2eManagementURL()
	tenant := fmt.Sprintf("receipts-%d", time.Now().UnixNano())
	const device = "meter"
	e2eCreateTenant(t, base, tenant, tenant)
	e2eCreateDevice(t, base, tenant, device, "energy-storage")
	client := mustMQTTDeviceClient(t, os.Getenv("EMQX_URL"), tenant, tenant, device)
	defer client.Disconnect(250)
	topic := contractsMustTopic(t, tenant, device, contracts.TopicSuffixTelemetry)
	for id, value := range map[string]int{"bad": 101, "good": 50} {
		publishMQTTJSON(t, client, topic, map[string]any{"msgId": id, "ts": time.Now().UnixMilli(), "tenantId": tenant, "deviceId": device, "type": "telemetry", "version": "v1", "payload": map[string]int{"soc": value}})
	}
	url := base + "/device-api/v1/tenants/" + tenant + "/devices/" + device + "/telemetry/receipts"
	waitFor(t, 15*time.Second, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), "POST", url, strings.NewReader(`{"messageIds":["bad","good","absent"]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.SetBasicAuth(tenant, "example-device-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var got contracts.TelemetryReceipts
		return resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&got) == nil && len(got.MessageIDs) == 1 && got.MessageIDs[0] == "good" && len(got.Rejected) == 1 && got.Rejected["bad"] != ""
	})
}

type commandEnvelope struct {
	ExpiresAt time.Time       `json:"expiresAt"`
	ID        string          `json:"id"`
	TenantID  string          `json:"tenantId"`
	DeviceID  string          `json:"deviceId"`
	Status    string          `json:"status"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"createdAt"`
}

func waitForCommandEnvelope(t *testing.T, ch <-chan commandEnvelope) commandEnvelope {
	t.Helper()
	select {
	case env := <-ch:
		return env
	case <-time.After(60 * time.Second):
		t.Fatal("timed out waiting for command envelope")
	}
	return commandEnvelope{}
}

func tdengineTelemetryCount(dsn, tenantID, deviceID string) (int, error) {
	db, err := sql.Open("taosRestful", dsn)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var count int
	query := fmt.Sprintf("select count(*) from telemetry_v2 where tenant_id='%s' and device_id='%s';", tenantID, deviceID)
	if err := db.QueryRow(query).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func mqttReachable(url string) bool {
	opts := mqtt.NewClientOptions().AddBroker(url)
	opts.SetClientID(fmt.Sprintf("iot-device-worker-probe-%d", time.Now().UnixNano()))
	opts.SetUsername("iot-service")
	opts.SetPassword(envOr("EMQX_PASSWORD", "local-mqtt-service-password"))
	opts.SetConnectTimeout(3 * time.Second)
	client := mqtt.NewClient(opts)
	token := client.Connect()
	token.Wait()
	if err := token.Error(); err != nil {
		return false
	}
	client.Disconnect(250)
	return true
}

func mustMQTTDeviceClient(t *testing.T, brokerURL, clientID, tenantID, deviceID string) mqtt.Client {
	t.Helper()
	opts := mqtt.NewClientOptions().AddBroker(brokerURL)
	opts.SetClientID(clientID)
	opts.SetUsername(tenantID + ":" + deviceID)
	opts.SetPassword("example-device-secret")
	opts.SetConnectTimeout(5 * time.Second)
	opts.SetAutoReconnect(false)
	client := mqtt.NewClient(opts)
	token := client.Connect()
	token.Wait()
	if err := token.Error(); err != nil {
		t.Fatalf("MQTT device connect error = %v", err)
	}
	return client
}

func publishMQTTJSON(t *testing.T, client mqtt.Client, topic string, body map[string]any) {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	token := client.Publish(topic, 1, false, payload)
	token.Wait()
	if err := token.Error(); err != nil {
		t.Fatalf("publish error = %v", err)
	}
}

func contractsMustTopic(t *testing.T, tenantID, deviceID, suffix string) string {
	t.Helper()
	topic, err := contracts.BuildDeviceTopic(tenantID, deviceID, suffix)
	if err != nil {
		t.Fatalf("%s topic error = %v", suffix, err)
	}
	return topic
}

func e2eCreateTenant(t *testing.T, baseURL, id, name string) {
	t.Helper()
	e2ePostJSON(t, baseURL+"/api/v1/tenants", map[string]any{
		"id":   id,
		"name": name,
	})
}

func e2eCreateDevice(t *testing.T, baseURL, tenantID, deviceID, productID string) {
	t.Helper()
	e2ePostJSON(t, baseURL+"/api/v1/tenants/"+tenantID+"/devices", map[string]any{
		"deviceId":  deviceID,
		"productId": productID,
		"secret":    "example-device-secret",
	})
}

func e2eManagementURL() string {
	return strings.TrimRight(envOr("IOT_E2E_API_URL", "http://127.0.0.1:8080"), "/")
}

func e2eRequest(method, url string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+envOr("MANAGEMENT_API_TOKEN", "local-development-token"))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return (&http.Client{Timeout: 10 * time.Second}).Do(req)
}

func e2ePostJSON(t *testing.T, url string, body map[string]any, out ...any) {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	resp, err := e2eRequest(http.MethodPost, url, strings.NewReader(string(payload)))
	if err != nil {
		t.Fatalf("http.Post() error = %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.Fatalf("status code = %d", resp.StatusCode)
	}
	if len(out) > 0 {
		if err := json.NewDecoder(resp.Body).Decode(out[0]); err != nil {
			t.Fatalf("Decode() error = %v", err)
		}
	}
}

func e2eGetJSON(url string, out any) error {
	resp, err := e2eRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("status code = %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("timeout after %s", timeout)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

// Uses real PostgreSQL and TDengine to exercise the compensation path without
// publishing a Kafka event (the PG-commit/Kafka-failure window).
func TestE2ETelemetryCompensation(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("set IOT_E2E=1")
	}
	dsn := envOr("POSTGRES_DSN", "postgres://iot:iot123@localhost:5432/iot?sslmode=disable")
	store, err := pgstore.OpenPostgresStore(dsn, 5*time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	tenant := "comp-" + suffix
	deviceID := "d"
	if _, err := store.CreateTenantContext(t.Context(), device.Tenant{ID: tenant, Name: tenant}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateDeviceContext(t.Context(), device.Device{TenantID: tenant, DeviceID: deviceID, ProductID: "p", Secret: "example-deviceID-secret"}); err != nil {
		t.Fatal(err)
	}
	first, err := store.RestoreTelemetryContext(t.Context(), telemetry.Record{MsgID: "comp-" + suffix, TenantID: tenant, DeviceID: deviceID, Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"z":1,"a":2.00}`), ReceivedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	tdDSN := envOr("TDENGINE_DSN", "root:taosdata@http(127.0.0.1:6041)/iot")
	writer, err := tdengine.New(tdengine.Config{DSN: tdDSN, Table: "telemetry_v2"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	td, err := sql.Open("taosRestful", tdDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer td.Close()
	checkDigest := func() {
		t.Helper()
		var hash string
		var size int
		q := fmt.Sprintf("SELECT payload_hash,payload_bytes FROM telemetry_v2 WHERE tenant_id='%s' AND device_id='d' AND msg_id='%s'", tenant, first.MsgID)
		if err := td.QueryRow(q).Scan(&hash, &size); err != nil {
			t.Fatal(err)
		}
		var payload []byte
		if err := db.QueryRow(`SELECT payload FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND msg_id=$3`, tenant, deviceID, first.MsgID).Scan(&payload); err != nil {
			t.Fatal(err)
		}
		if hash != fmt.Sprintf("%x", sha256.Sum256(payload)) || size != len(payload) {
			t.Fatalf("TDengine digest=%s bytes=%d PostgreSQL payload=%q", hash, size, payload)
		}
	}
	if err := writer.WriteTelemetryContext(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	checkDigest()
	if _, err := db.Exec(`WITH moved AS (UPDATE telemetry_records SET received_at=NOW()-interval '3 minutes' WHERE msg_id=$1 AND tenant_id=$2
 RETURNING tenant_id,device_id,msg_id,received_at)
 UPDATE telemetry_receipts r SET received_at=m.received_at FROM moved m
 WHERE (r.tenant_id,r.device_id,r.msg_id)=(m.tenant_id,m.device_id,m.msg_id)`, first.MsgID, tenant); err != nil {
		t.Fatal(err)
	}
	rows, cursor, err := store.ClaimUnwrittenTelemetry(context.Background(), 0, 0, []string{tenant}, 1)
	if err != nil || len(rows) != 1 || cursor == 0 {
		t.Fatalf("scoped scan len=%d cursor=%d err=%v", len(rows), cursor, err)
	}
	next, _, err := store.ClaimUnwrittenTelemetry(context.Background(), 0, cursor, []string{tenant}, 1)
	if err != nil || len(next) != 0 {
		t.Fatalf("cursor did not advance: %v %v", next, err)
	}
	foreign, _, err := store.ClaimUnwrittenTelemetry(context.Background(), 0, 0, []string{"not-this-tenant"}, 1)
	if err != nil || len(foreign) != 0 {
		t.Fatal("scan leaked foreign tenants")
	}
	if _, err := db.Exec(`UPDATE telemetry_records SET compensation_until=now() WHERE tenant_id=$1`, tenant); err != nil {
		t.Fatal(err)
	}
	worker := pipeline.NewWorker(pipeline.WorkerConfig{TenantIDs: []string{tenant}}, store, writer, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	waitFor(t, 70*time.Second, func() bool {
		var written bool
		err := db.QueryRow(`SELECT tdengine_written FROM telemetry_records WHERE msg_id=$1 AND tenant_id=$2`, first.MsgID, tenant).Scan(&written)
		return err == nil && written
	})
	checkDigest()
	count, err := tdengineTelemetryCount(tdDSN, tenant, deviceID)
	if err != nil || count != 1 {
		t.Fatalf("compensated TD rows=%d err=%v", count, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker shutdown stalled")
	}
}

func TestE2ECompensateLargePayloads(t *testing.T) {
	if os.Getenv("IOT_E2E_LOAD") == "" {
		t.Skip("set IOT_E2E_LOAD")
	}
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tenant := fmt.Sprintf("large-%d", time.Now().UnixNano())
	if _, err = db.Exec(`INSERT INTO tenants(id,name)VALUES($1,$1)`, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO devices(tenant_id,device_id,product_id,secret_hash)VALUES($1,'d','meter','test')`, tenant); err != nil {
		t.Fatal(err)
	}
	// The 256 MiB release worker handles this 375 MiB backlog without a second
	// in-process worker. Rows use legal JSON and production receipt timestamps.
	if _, err = db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT $1,'d',n::text,(extract(epoch FROM now())*1000)::bigint,'telemetry','v1',jsonb_build_object('raw',repeat('x',768*1024)),now()-interval '3 minutes' FROM generate_series(1,500)n`, tenant); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 150*time.Second, func() bool {
		var n int
		return db.QueryRow(`SELECT count(*) FROM telemetry_records WHERE tenant_id=$1 AND tdengine_written`, tenant).Scan(&n) == nil && n == 500
	})
	n, err := tdengineTelemetryCount(os.Getenv("TDENGINE_DSN"), tenant, "d")
	if err != nil || n != 500 {
		t.Fatalf("TDengine rows=%d err=%v", n, err)
	}
}

func TestCompensationWhileMQTTOffline(t *testing.T) {
	if os.Getenv("IOT_COLD_START") != "1" {
		t.Skip("requires a restarted worker with EMQX offline")
	}
	const tenant, device = "mqtt-offline-compensation", "meter"
	base := e2eManagementURL()
	e2eCreateTenant(t, base, tenant, tenant)
	e2eCreateDevice(t, base, tenant, device, "product-x")
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at) VALUES($1,$2,'missed',$3,'telemetry','v1','{"n":1}',now()-interval '3 minutes')`, tenant, device, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	// This second reading exists only on Kafka, so compensation alone cannot
	// satisfy the assertion if startup still waits for MQTT.
	now := time.Now().UTC()
	value, err := json.Marshal(telemetry.Record{TenantID: tenant, DeviceID: device, MsgID: "kafka-only", Ts: now.UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"n":2}`), ReceivedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	writer := pipeline.NewBusinessKafkaWriter(splitCSV(os.Getenv("KAFKA_BROKERS")), "iot.telemetry")
	defer writer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(device), Value: value}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 70*time.Second, func() bool {
		var written int
		return db.QueryRow(`SELECT count(*) FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND msg_id IN ('missed','kafka-only') AND tdengine_written`, tenant, device).Scan(&written) == nil && written == 2
	})
	if n, err := tdengineTelemetryCount(os.Getenv("TDENGINE_DSN"), tenant, device); err != nil || n != 2 {
		t.Fatalf("TDengine count=%d err=%v", n, err)
	}
}
