package console

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/kafkaclient"
	"iot/internal/kafkatest"
	"iot/internal/pipeline"
	"iot/internal/telemetry"
)

// Exercise timestamp seek and exact-offset confirmation against a real broker.
// Two gateways sharing Postgres may confirm the same row concurrently.
func TestConcurrentSelectedReplay(t *testing.T) {
	brokers := os.Getenv("IOT_KAFKA_TEST_BROKERS")
	if brokers == "" {
		t.Skip("set IOT_KAFKA_TEST_BROKERS")
	}
	db, _ := isolatedConsoleDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	prefix := fmt.Sprintf("iot-confirm-%d", time.Now().UnixNano())
	b := letterBroker{strings.Split(brokers, ","), prefix + "-dlq", prefix + "-telemetry", prefix + "-command"}
	client := kafka.Client{Transport: kafkaclient.Transport(), Addr: kafka.TCP(b.brokers...)}
	topics := []string{b.topic, b.telemetry}
	var configs []kafka.TopicConfig
	for _, name := range topics {
		configs = append(configs, kafka.TopicConfig{Topic: name, NumPartitions: 1, ReplicationFactor: 1})
	}
	resp, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: configs})
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range resp.Errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	defer client.DeleteTopics(context.Background(), &kafka.DeleteTopicsRequest{Topics: topics})
	for _, name := range topics {
		if err := kafkatest.WaitForTopic(ctx, &client, name); err != nil {
			t.Fatal(err)
		}
	}
	at := time.Now().UTC()
	payload, err := json.Marshal(telemetry.Record{MsgID: "reading", TenantID: "alpha", DeviceID: "meter", ReceivedAt: at, Ts: at.UnixMilli(), Type: "telemetry", Version: "1", Payload: json.RawMessage(`{"private":"keep-out"}`)})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(pipeline.DeadLetter{Stage: contracts.StageTelemetryTDengine, OccurredAt: at.Add(-7 * time.Minute).Format(time.RFC3339Nano), ValueBase64: base64.StdEncoding.EncodeToString(payload), Key: "meter", SourceTopic: b.telemetry})
	writer := kafka.Writer{Transport: kafkaclient.Transport(), Addr: client.Addr, Topic: b.topic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
	if err := writer.WriteMessages(ctx, kafka.Message{Time: at, Value: raw}); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	scope := alertScope{Service: "device-worker", Stage: contracts.StageTelemetryTDengine, At: at.Add(time.Second)}
	rows, partial, err := b.list(ctx, scope, "alpha")
	if err != nil || partial || len(rows) != 1 || !rows[0].Replayable {
		t.Fatalf("list: rows=%v partial=%v err=%v", rows, partial, err)
	}
	ref := rows[0].Ref
	if _, err := b.exact(ctx, scope, "beta", ref); err == nil {
		t.Fatal("cross-tenant read")
	}
	tampered := ref
	tampered.Digest = strings.Repeat("0", 64)
	if _, err := b.exact(ctx, scope, "alpha", tampered); err == nil {
		t.Fatal("digest not checked")
	}
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(scope) }))
	defer agent.Close()
	g := gateway{letters: &b, db: db, client: agent.Client(), agent: agent.URL, config: config{SessionKey: strings.Repeat("s", 32)}}
	id := strings.Repeat("a", 64)
	actor := person{name: "operator", account: account{Access: Access{PlatformAlerts: true, Tenants: map[string]Grant{"alpha": {Write: true}}}}}
	request := func(body string) *http.Request {
		r := httptest.NewRequest("POST", "/", strings.NewReader(body))
		r.SetPathValue("tenant", "alpha")
		r.SetPathValue("id", id)
		return r.WithContext(context.WithValue(ctx, personKey{}, actor))
	}
	body, _ := json.Marshal(ref)
	w := httptest.NewRecorder()
	g.previewReplay(w, request(string(body)))
	var preview struct{ Preview struct{ Token string } }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &preview) != nil || preview.Preview.Token == "" {
		t.Fatalf("preview: %d %s", w.Code, w.Body)
	}
	confirm, _ := json.Marshal(map[string]string{"token": preview.Preview.Token})
	// A different write permission cannot redeem a replay token, even if
	// the operator still has access to the same tenant and alert.
	actor.Tenants["alpha"] = Grant{Permissions: []string{"command:send"}}
	denied := httptest.NewRecorder()
	g.confirmAlertAction(denied, request(string(confirm)))
	if denied.Code != http.StatusForbidden {
		t.Fatalf("expected forbidden replay, got %d", denied.Code)
	}
	actor.Tenants["alpha"] = Grant{Permissions: []string{"dlq:replay"}}
	done := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() { w := httptest.NewRecorder(); g.confirmAlertAction(w, request(string(confirm))); done <- w }()
	}
	for range 2 {
		res := <-done
		if res.Code != 200 {
			t.Fatalf("confirm: %d %s", res.Code, res.Body)
		}
	}
	var completed int
	if err = db.QueryRow("SELECT count(*) FROM console_dlq_replays WHERE completed_at IS NOT NULL").Scan(&completed); err != nil || completed != 1 {
		t.Fatalf("ledger completed=%d err=%v", completed, err)
	}
	target := b
	target.topic = b.telemetry
	_, parts, err := target.partitions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := target.connect(ctx, parts[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	last, err := conn.ReadLastOffset()
	if err != nil || last != 1 {
		t.Fatalf("expected a single delivery, offset=%d err=%v", last, err)
	}
	msg, err := conn.ReadMessage(2 << 20)
	if err != nil || string(msg.Value) != string(payload) {
		t.Fatalf("wrong replayed record: %v", err)
	}
}
