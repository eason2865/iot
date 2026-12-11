package platform_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	_ "github.com/taosdata/driver-go/v3/taosRestful"

	"iot/internal/contracts"
	"iot/internal/platform"
)

func TestE2ESchemeTelemetryCommandAck(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("set IOT_E2E=1 to run the end-to-end local stack test")
	}

	metrics := platform.NewMetrics()

	kafkaBrokers := splitCSV(envOr("KAFKA_BROKERS", "localhost:9092"))
	emqxURL := envOr("EMQX_URL", "tcp://127.0.0.1:1883")
	tdengineDSN := envOr("TDENGINE_DSN", "root:taosdata@http(127.0.0.1:6041)/iot")

	publisher, err := platform.NewKafkaPublisher(platform.KafkaPublisherConfig{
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
	tenantID := fmt.Sprintf("tenant-%d", time.Now().UnixNano())
	deviceID := fmt.Sprintf("device-%d", time.Now().UnixNano())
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
		var status platform.DeviceStatus
		if err := e2eGetJSON(baseURL+"/api/v1/tenants/"+tenantID+"/devices/"+deviceID+"/status", &status); err != nil {
			return false
		}
		return status.Online && !status.LastSeenAt.IsZero()
	})

	waitFor(t, 60*time.Second, func() bool {
		var page struct {
			Items []platform.TelemetryRecord `json:"items"`
		}
		if err := e2eGetJSON(baseURL+"/api/v1/tenants/"+tenantID+"/devices/"+deviceID+"/telemetry", &page); err != nil {
			return false
		}
		return len(page.Items) >= 1
	})

	waitFor(t, 60*time.Second, func() bool {
		got, err := tdengineTelemetryCount(tdengineDSN, tenantID, deviceID)
		return err == nil && got >= 1
	})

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

	var created platform.Command
	e2ePostJSON(t, baseURL+"/api/v1/tenants/"+tenantID+"/devices/"+deviceID+"/commands", map[string]any{
		"payload": map[string]any{
			"switch": "on",
		},
	}, &created)

	gotCommand := waitForCommandEnvelope(t, commandCh)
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
		var got platform.Command
		if err := e2eGetJSON(baseURL+"/api/v1/tenants/"+tenantID+"/commands/"+created.ID, &got); err != nil {
			return false
		}
		return got.Status == platform.CommandStatusAcked
	})
	// A replay of an already ACKed event must not reach the real device again.
	if err := publisher.PublishCommand(context.Background(), created); err != nil {
		t.Fatal(err)
	}
	select {
	case duplicate := <-commandCh:
		t.Fatalf("ACKed command was delivered twice: %s", duplicate.ID)
	case <-time.After(3 * time.Second):
	}

}

type commandEnvelope struct {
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
	opts.SetPassword("secret-1")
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
		"secret":    "secret-1",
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
	store, err := platform.OpenPostgresStore(dsn, 5*time.Minute, true)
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
	device := "d"
	if _, err := store.CreateTenantContext(t.Context(), platform.Tenant{ID: tenant, Name: tenant}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateDeviceContext(t.Context(), platform.Device{TenantID: tenant, DeviceID: device, ProductID: "p", Secret: "s"}); err != nil {
		t.Fatal(err)
	}
	env := contracts.Envelope{MsgID: "comp-" + suffix, TenantID: tenant, DeviceID: device, Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"x":1}`)}
	if _, err := store.RecordTelemetryContext(t.Context(), env); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE telemetry_records SET received_at=NOW()-interval '3 minutes' WHERE msg_id=$1 AND tenant_id=$2`, env.MsgID, tenant); err != nil {
		t.Fatal(err)
	}
	rows, cursor, err := store.ClaimUnwrittenTelemetry(context.Background(), time.Now(), 0, []string{tenant}, 1)
	if err != nil || len(rows) != 1 || cursor == 0 {
		t.Fatalf("scoped scan len=%d cursor=%d err=%v", len(rows), cursor, err)
	}
	next, _, err := store.ClaimUnwrittenTelemetry(context.Background(), time.Now(), cursor, []string{tenant}, 1)
	if err != nil || len(next) != 0 {
		t.Fatalf("cursor did not advance: %v %v", next, err)
	}
	foreign, _, err := store.ClaimUnwrittenTelemetry(context.Background(), time.Now(), 0, []string{"not-this-tenant"}, 1)
	if err != nil || len(foreign) != 0 {
		t.Fatal("scan leaked foreign tenants")
	}
	if _, err := db.Exec(`UPDATE telemetry_records SET compensation_until=now() WHERE tenant_id=$1`, tenant); err != nil {
		t.Fatal(err)
	}
	tdDSN := envOr("TDENGINE_DSN", "root:taosdata@http(127.0.0.1:6041)/iot")
	writer, err := platform.NewTDengineWriter(platform.TDengineConfig{DSN: tdDSN, Table: "telemetry_v2"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	worker := platform.NewWorker(platform.WorkerConfig{TenantIDs: []string{tenant}}, store, writer, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	waitFor(t, 70*time.Second, func() bool {
		var written bool
		err := db.QueryRow(`SELECT tdengine_written FROM telemetry_records WHERE msg_id=$1 AND tenant_id=$2`, env.MsgID, tenant).Scan(&written)
		return err == nil && written
	})
	count, err := tdengineTelemetryCount(tdDSN, tenant, device)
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
